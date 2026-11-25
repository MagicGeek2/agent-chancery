"""Check that partial ACP frames are assigned at their first read."""

import json
from textwrap import dedent

import pytest

from contract.mcp_cases import accepted, chunk, eventually, native_result, native_session, pages, prompt, settled
from peers.control import startup_steps
from unit.test_a_regressions import _retained


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_acp_late_split_frame_and_same_message_tail_stay_out_of_next_turn(lab, provider):
    session = native_session(provider)
    marker = "old-tail-first-fragment"
    read_witness = lab.directory / "prefix-read"
    hooks = lab.directory / "receive-hook"
    hooks.mkdir()
    (hooks / "sitecustomize.py").write_text(dedent(f"""
        from pathlib import Path
        from chancery.tasks.controller import Controller

        original_read = Controller._read_native_stdout

        def witnessed_read(self, fd, size):
            block, window = original_read(self, fd, size)
            if {marker.encode()!r} in block and not block.endswith(b"\\n"):
                Path({str(read_witness)!r}).touch()
            return block, window

        Controller._read_native_stdout = witnessed_read
    """), encoding="utf-8")

    def tagged(text, message_id):
        step = chunk(provider, session, text)
        step["send"]["params"]["update"]["messageId"] = message_id
        return step

    old_id = "old-message-first-seen-after-terminal"
    crossing = tagged(marker, old_id)["send"]
    wire = json.dumps(crossing) + "\n"
    related = tagged("old-tail-next-fragment", old_id)
    lab.peers.plan(provider, [
        *startup_steps(provider, lab.workspace, session_id=session),
        prompt(session, "original"), tagged("original answer", "original-message"),
        native_result("original", stopReason="end_turn"), {"gate": "before-prefix"},
        {"raw": wire[:-5]}, prompt(session, "followup", "next prompt"),
        {"raw": wire[-5:]}, related, {"gate": "before-current-activity", "fault": "cross-window-old-tail"},
        tagged("current answer", "current-message"), {"gate": "before-current-terminal"},
        native_result("followup", stopReason="end_turn"),
    ])
    mcp = lab.serve(env={"PYTHONPATH": str(hooks)})
    first = accepted(mcp.dispatch(provider), provider)
    task_id = first["task_id"]
    original = settled(mcp, task_id)
    lab.peers.release(provider, "before-prefix")
    eventually(read_witness.exists, bool)
    later = accepted(mcp.call("followup", task_id=task_id, request_key="next", instruction="next prompt"), provider)
    lab.peers.wait_gate(provider, "before-current-activity")
    old_frames = _retained(lab, task_id,
                           lambda frame: frame.get("params", {}).get("update", {}).get("messageId") == old_id, count=2)
    current = eventually(lambda: mcp.call("status", task_id=task_id),
                         lambda row: (row["projection"].get("consumed_seq") or 0) >= old_frames[-1][0]["seq"])
    assert current["operation_id"] == later["operation_id"]
    assert not current["prompt_terminal"] and current["native_start_evidence"] is None
    assert pages(mcp, "result", task_id=task_id, turn_id=current["turn_id"])[1] == ""
    first_record, first_frame = old_frames[0]
    assert first_frame == crossing
    assert first_record["operation_id"] == original["operation_id"]
    assert first_record["turn_id"] == first_record["receive_window"]["turn_id"] == original["turn_id"]

    lab.peers.release(provider, "before-current-activity")
    lab.peers.wait_gate(provider, "before-current-terminal")
    opened = eventually(lambda: mcp.call("status", task_id=task_id), lambda row: row["native_start_evidence"])
    [(recorded_open, _)] = _retained(lab, task_id, lambda frame: frame.get("params", {}).get(
        "update", {}).get("messageId") == "current-message")
    assert opened["native_start_evidence"]["native_record_ref"]["seq"] == recorded_open["seq"]
    lab.peers.release(provider, "before-current-terminal")
    assert settled(mcp, task_id)["turn_id"] == current["turn_id"]
    assert pages(mcp, "result", task_id=task_id, turn_id=original["turn_id"])[1] == "original answer"
    assert pages(mcp, "result", task_id=task_id, turn_id=current["turn_id"])[1] == "current answer"
    assert mcp.close() == 0
