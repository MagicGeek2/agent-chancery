"""An inconclusive original writer check is repeated after authenticated history I/O."""

import json

import pytest

from tests.contract.mcp_cases import accepted, db_read, eventually, ref, released_owner
from tests.peers.codex_frames import history_steps, initialize_steps, terminal_turn, turn_steps
from tests.unit.codex_service_cases import OTHER_TURN, child_probe, head_when, opening, serve_codex


@pytest.mark.parametrize(("first", "second"), [
    ("UNKNOWN", "EXITED"), ("UNKNOWN", "UNKNOWN"), ("UNKNOWN", "ALIVE"),
    ("EXITED", None), ("ALIVE", None),
])
def test_codex_takeover_rechecks_only_an_inconclusive_original_writer(lab, first, second):
    original_env = child_probe(lab, """
        from chancery.native import process
        from chancery.tasks import modeb_controller

        process.writer_launch_identity = lambda pid, _: {"pid": pid, "scope": "codex-census-fixture"}
        modeb_controller.snapshot_writer_processes = lambda identity: identity
    """, name="original-writer-census")
    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    owner = serve_codex(lab, env=original_env)
    receipt = accepted(owner.dispatch("codex"), "codex")
    original = head_when(owner, receipt, lambda row: row["native_start_evidence"])
    assert owner.kill() < 0
    lab.peers.wait_for("codex", lambda event: event["event"] == "exit")
    task, turn = original["task_id"], original["turn_id"]
    [(binding,)] = db_read(lab, "SELECT binding FROM turn WHERE turn_id=?", (turn,))
    identity = json.loads(binding)["writer_process_identity"]
    assert identity["pid"] == lab.peers.events("codex")[0]["pid"]
    log = lab.directory / "original-census"
    env = child_probe(lab, f"""
        from pathlib import Path
        import json
        from chancery.native import process
        from chancery.tasks.modeb import ModeBTaskService

        # Limit the census to startup. The maintenance timer and a later
        # status-triggered answer refresh are separate observation rounds.
        ModeBTaskService._recheck_exited_writers = lambda self: None
        ModeBTaskService._resume_process_answer = lambda self, head: None
        census = Path({str(log)!r})
        def observe(identity):
            assert identity == {identity!r}
            status = {second or first!r} if census.exists() else {first!r}
            with census.open("a") as stream:
                print(json.dumps([status, identity]), file=stream)
            return process.ProcessExit[status]
        process.native_writer_state = observe
    """, name="first-startup-writer-census")
    external = {**terminal_turn(OTHER_TURN), "status": "inProgress", "completedAt": None}
    unproved = terminal_turn(status="interrupted", completed_at=False)
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(
        lab.workspace, other_process=True, turns=[[external, unproved]],
    )], connection=2)
    reader = serve_codex(lab, env=env)
    eventually(lambda: released_owner(lab, task, 2), bool)
    expected = [first, second] if second is not None else [first]
    assert [json.loads(line) for line in log.read_text().splitlines()] == [[state, identity] for state in expected]
    [result] = db_read(lab, """
        SELECT b.terminal_kind,c.state,c.proof,b.binding FROM turn b
        JOIN capacity c ON c.op=b.op WHERE b.turn_id=?
    """, (turn,))
    assert json.loads(result[3])["writer_process_identity"] == identity
    view = reader.call("status", task_id=task)
    assert ref(view) == ref(original)
    if expected[-1] == "EXITED":
        assert result[:2] == ("interrupted", "released")
        assert json.loads(result[2])["turn_id"] == turn
        assert view["terminal_basis"]["reason"] == "original_native_process_exited"
        assert view["prompt_terminal"] and view["business_outcome"] == "unknown"
    else:
        assert result[:3] == (None, "held", None)
        assert not view["prompt_terminal"]
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert not lab.peers.received("codex", method="turn/interrupt")
    assert reader.close() == 0
    observed_methods = {row["method"] for row in lab.peers.received("codex", connection=2)}
    assert observed_methods == {"initialize", "initialized", "thread/read", "thread/turns/list"}
    assert not lab.peers.events("codex", connection=3)
