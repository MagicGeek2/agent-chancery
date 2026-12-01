"""Terminal status, text completeness, and final-answer attribution are independent."""

from contextlib import closing
import json
import sqlite3

import pytest

from chancery.state.cutover import _fence
from fixtures.hosts.interaction_wire import prefix, update
from tests.contract.mcp_cases import accepted, chunk, details, native_result, pages, settled


@pytest.mark.parametrize("provider", ("kimi", "dsh"))
@pytest.mark.parametrize("stop_reason", ("end_turn", "cancelled"))
def test_acp_keeps_bound_text_without_guessing_the_final_part(lab, provider, stop_reason):
    steps, session = prefix(lab, provider)
    fragments = ("Checking the inputs.\n", "Found the source.\n", "The answer is blue.")
    lab.peers.plan(provider, [
        *steps, chunk(provider, session, fragments[0], message="before"),
        update(session, "tool_call", toolCallId="read-source", title="Read source", kind="read", status="completed"),
        chunk(provider, session, fragments[1], message="after"),
        chunk(provider, session, fragments[2], message="reply"),
        native_result("first-prompt", stopReason=stop_reason),
    ])
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch(provider), provider)
    task = receipt["task_id"]
    head = settled(mcp, task, stop=stop_reason)
    scope = {"task_id": task, "turn_id": head["turn_id"]}
    first, text = pages(mcp, "result", section="answer", limit=11, **scope)
    assert first["final"] is False and text == "".join(fragments)
    assert first["business_outcome"]["state"] == "unknown"
    attribution = first["answer_attribution"]
    assert attribution["complete"] is (stop_reason == "end_turn")
    assert attribution["final_separated"] is False and attribution["reason"]
    assert head["answer_attribution"] == mcp.call("status", task_id=task)["answer_attribution"] == attribution
    next_page = mcp.call("result", section="answer", offset=first["next_offset"],
                         snapshot_sha256=first["snapshot_sha256"], **scope)
    assert next_page["answer_attribution"] == attribution
    transcript = details(mcp, task, "transcript", turn_id=scope["turn_id"])
    assert transcript["answer_attribution"] == attribution
    assert [entry["text"] for entry in transcript["entries"] if entry["kind"] == "agent_text"] == list(fragments)
    assert [entry["kind"] for entry in transcript["entries"]] == ["agent_text", "tool", "agent_text", "agent_text"]
    [turn] = details(mcp, task, "turns", turn_id=scope["turn_id"])["turns"]
    assert turn["answer_attribution"] == attribution
    assert mcp.close() == 0

    # Model an archive produced before ACP terminal attribution was recorded.
    database = lab.root / "store/state.sqlite3"
    with closing(sqlite3.connect(database)) as db, db:
        db.execute("UPDATE turn SET outcome_json=json_remove(outcome_json,'$.answer_attribution') WHERE turn_id=?",
                   (scope["turn_id"],))
    reader = lab.serve()
    original = reader.call("result", section="answer", **scope)
    assert original["answer_attribution"] == attribution and original["text"] == text
    assert original["snapshot_sha256"] == first["snapshot_sha256"]
    assert reader.close() == 0
    _fence(lab.root, "a" * 32, "read_only")
    offline = lab.cli("state", "read", "--state-dir", lab.root, "--task-id", task, "--turn-id", scope["turn_id"])
    assert offline.returncode == 0, offline.stdout or offline.stderr
    archived = json.loads(offline.stdout)
    assert archived["final"] is False and archived["business_outcome"] == first["business_outcome"]
    assert archived["answer_attribution"] == attribution and archived["text"] == text
    assert archived["snapshot_sha256"] == first["snapshot_sha256"]
