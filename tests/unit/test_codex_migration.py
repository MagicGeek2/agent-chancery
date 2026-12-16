"""Exercise Codex state across shutdown and cold restoration."""

import json

import pytest

from contract.mcp_cases import accepted, db_read, ref
from peers.codex_frames import TURN_ID, history_steps, initialize_steps, terminal_turn, turn_steps
from unit.codex_service_cases import (
    delivered_answer, final_item, head_when, opening, serve_codex,
)

def cli(lab, *args):
    run = lab.cli(*args)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)


def restore(lab, archive, root, backups):
    cli(lab, "state", "verify", "--backup", archive)
    body = cli(lab, "state", "restore", "--state-dir", root, "--backup-dir", backups, "--backup", archive)
    assert body["status"] == "restored"


def save(lab, backups):
    body = cli(lab, "state", "backup", "--state-dir", lab.root, "--backup-dir", backups)
    cli(lab, "state", "verify", "--backup", body["backup"])
    return body["backup"]


@pytest.fixture
def archive_directory(lab):
    backups = lab.directory / "archives"
    backups.mkdir(mode=0o700)
    return backups

@pytest.mark.parametrize("cold_restore", [False, True], ids=["same-root", "cold-restore"])
def test_codex_normal_shutdown_keeps_unconfirmed_round_recoverable(
    lab, archive_directory, cold_restore,
):
    lab.peers.plan("codex", [
        *opening(lab), *history_steps(lab.workspace), *turn_steps(), {"gate": "shutdown-before-native-stop"},
    ])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex", key="incomplete-round"), "codex")
    original = head_when(owner, receipt, lambda row: row.get("turn_id") and row.get("write_status") == "written")
    lab.peers.wait_gate("codex", "shutdown-before-native-stop")
    assert not original["prompt_terminal"] and original["write_status"] == "written"
    assert owner.close() == 0
    from tests.contract.mcp_cases import released_owner
    assert released_owner(lab, receipt["task_id"], 1)
    assert db_read(lab, "SELECT active FROM operation") == [(1,)]
    if cold_restore:
        cold = lab.directory / "unconfirmed-cold"
        restore(lab, save(lab, archive_directory), cold, archive_directory)
        lab.root = cold

    text = "history confirms the original interrupted observation"

    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]}),
    ], connection=2)
    reader = serve_codex(lab)
    restored = delivered_answer(reader, receipt, text)
    assert ref(restored) == ref(original)
    assert restored["write_status"] == "written"
    assert reader.close() == 0
    calls = lab.peers.received("codex", connection=2)
    assert {call["method"] for call in calls} == {
        "initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list",
    }
    assert len(lab.peers.received("codex", method="turn/start")) == 1
