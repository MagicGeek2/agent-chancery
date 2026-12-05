"""Exercise the original operation through stdio and read its independent evidence."""

from contextlib import closing
from datetime import UTC, datetime
import json
from pathlib import Path
import sqlite3

import pytest

from chancery.hosts import events
from chancery.state import State
from chancery.state.v026 import OperationRef
from fixtures.hosts.interaction_wire import prefix, update
from tests.contract.mcp_cases import (
    accepted, chunk, db_read, details, eventually, native_recv, native_result, pages, prompt, ref, retired, settled,
)
from tests.contract.test_hosts import _child_patch
from tests.contract.test_v024_migration import USAGE_PROMPT, publish_native_usage
from tests.contract.test_v026_agy_respond import _recorded, _start
from tests.contract.v024_cases import connect, plan_acp
from tests.contract.v024_codex_cases import begin_codex, final_turn, opening
from tests.peers.codex_frames import turn_steps
from tests.peers.control import startup_steps


def _business(lab, operation_id):
    return db_read(lab, "SELECT state,reason FROM v026_business_outcome WHERE operation_id=?", (operation_id,))


def _usage_report(lab, task):
    report = lab.cli("usage", "report", "--state-dir", lab.root, "--task-id", task)
    assert report.returncode == 0, report.stderr
    return json.loads(report.stdout)


@pytest.mark.parametrize("provider", ("kimi", "dsh", "agy", "codex"))
def test_blank_body_keeps_native_terminal_and_original_text_without_claiming_an_answer(lab, enable_agy, provider):
    blank = " \t\n "
    if provider == "codex":
        lab.peers.plan(provider, [*opening(lab), *turn_steps(), *final_turn(lab, text=blank)])
        mcp = connect(lab, codex=True)
        receipt, _ = begin_codex(mcp, lab)
    elif provider == "agy":
        _agy_plan(lab, answer=blank)
        mcp = connect(lab)
        receipt = accepted(mcp.dispatch(provider, model="gemini-4-neon"), provider)
    else:
        plan_acp(lab, provider, "Offline blank result", answer=blank)
        mcp = connect(lab)
        receipt = accepted(mcp.dispatch(provider, instruction="Offline blank result"), provider)
    task_id = receipt["task_id"]
    head = settled(mcp, task_id, stop="completed" if provider == "codex" else "end_turn")
    read = eventually(lambda: mcp.call("result", task_id=task_id, turn_id=head["turn_id"]),
                      lambda row: row.get("text") == blank)
    assert read["final"] is False
    assert read["answer_attribution"]["final_separated"] is False
    assert read["answer_attribution"]["complete"] is False
    assert read["answer_attribution"]["reason"] == "native_final_answer_blank"
    assert _business(lab, receipt["operation_id"])[0][0] == "unknown"
    assert read["business_outcome"]["state"] == "unknown"
    assert db_read(lab, "SELECT state,release_basis FROM v026_capacity") == [("released", "native_terminal")]

    # Reproduce a historical projection from before blank text was checked.
    table = "codex_task_turn" if provider == "codex" else "turn"
    with sqlite3.connect(lab.root / "store/state.sqlite3") as db:
        db.execute(f"""
            UPDATE {table} SET outcome_json=json_set(
                json_remove(outcome_json,'$.readable_reply','$.last_readable_answer_seq','$.answer_attribution'),
                '$.final',json('true'),'$.answer_ref',json('{{"source":"older_projection"}}')
            ) WHERE turn_id=?
        """, (head["turn_id"],))
        db.execute("UPDATE v026_business_outcome SET state='succeeded',reason='older_projection' WHERE operation_id=?",
                   (receipt["operation_id"],))
    previous, text = pages(mcp, "result", task_id=task_id, turn_id=head["turn_id"])
    assert text == blank and previous["snapshot_sha256"] == read["snapshot_sha256"]
    assert previous["final"] is False and previous["business_outcome"]["state"] == "unknown"
    assert previous["answer_attribution"]["reason"] == "native_final_answer_blank"
    [turn] = details(mcp, task_id, "turns", turn_id=head["turn_id"])["turns"]
    assert turn["final"] is False and turn["answer_attribution"] == previous["answer_attribution"]


def _agy_plan(lab, *, usage=True, answer="KITE-ACK", connection=1):
    session = "offline-agy-evidence"
    stop = next(frame["message"]["result"] for frame in _recorded("agy-success")
                if "stopReason" in frame["message"].get("result", {}))
    if not usage:
        stop = {"stopReason": stop["stopReason"]}
    lab.peers.plan("agy", [
        *_start(lab, session), native_recv("session/prompt", {"sessionId": session}, capture_id="prompt"),
        chunk("agy", session, answer), native_result("prompt", **stop),
    ], connection=connection)
    return session


def _acp_resume(lab, provider, session):
    if provider != "agy":
        return startup_steps(provider, lab.workspace, session_id=session, resume=True)
    steps = _start(lab, session)[:4]
    attach = steps[2]["recv"]
    attach["method"] = "session/resume"
    attach["params"]["sessionId"] = session
    return steps


@pytest.mark.parametrize("provider", ("agy", "kimi", "dsh"))
def test_hot_cancel_then_untagged_text_keeps_unknown_business_outcome(lab, enable_agy, provider):
    session = "offline-hot-original"
    startup = _start(lab, session) if provider == "agy" else startup_steps(provider, lab.workspace, session_id=session)
    configure = ({"configure": {"session_id": session, "options": startup[3]["send"]["result"]["configOptions"]}}
                 if provider == "agy" else startup[-1])
    text = "KITE-ACK"
    lab.peers.plan(provider, [
        *startup, prompt(session, "cancelled"),
        native_recv("session/cancel", {"sessionId": session}),
        native_result("cancelled", stopReason="cancelled"), configure,
        prompt(session, "next"), chunk("kimi", session, text),
        native_result("next", stopReason="end_turn"),
    ])
    # Keep the actual ACP connection alive between the two prompts.
    env = _child_patch(lab, """
from chancery.tasks.controller import Controller
Controller._ready_to_retire = lambda self: False
""")
    mcp = lab.serve(env=env)
    selection = {"model": "gemini-4-neon"} if provider == "agy" else {}
    task = accepted(mcp.dispatch(provider, **selection), provider)["task_id"]
    lab.peers.wait_for(provider, lambda row: row["event"] == "recv" and row["message"].get("method") == "session/prompt")
    assert mcp.call("cancel", task_id=task)["delivery"]["write_status"] == "written"
    first = settled(mcp, task, stop="cancelled")
    next_round = accepted(mcp.call("followup", task_id=task, request_key="next", instruction="Next answer"), provider)
    head = settled(mcp, task)
    assert head["operation_id"] == next_round["operation_id"] and head["turn_id"] != first["turn_id"]
    assert _business(lab, head["operation_id"]) == [("unknown", "previous_prompt_cancelled")]
    assert head["business_outcome"] == {"state": "unknown", "reason": "previous_prompt_cancelled"}
    assert head["final"] is False
    attribution = head["answer_attribution"]
    assert attribution["state"] == "limited" and attribution["previous_turn_id"] == first["turn_id"]
    assert attribution["complete"] is False and attribution["final_separated"] is False
    page, body = pages(mcp, "result", task_id=task, turn_id=head["turn_id"], limit=4)
    assert body == text and page["final"] is False and page["answer_attribution"] == attribution
    [turn] = details(mcp, task, "turns", turn_id=head["turn_id"])["turns"]
    assert turn["business_outcome"] == head["business_outcome"] and turn["final"] is False
    assert turn["native_binding"]["previous_turn_id"] == first["turn_id"]
    [done] = mcp.call("wait", tasks=[ref(head)], seconds=0)["completed"]
    [listed] = mcp.call("tasks", provider=provider)["tasks"]
    assert all(view["business_outcome"] == head["business_outcome"] and not view["final"] for view in (done, listed))
    if provider == "agy":
        eventually(lambda: db_read(lab, "SELECT turn_id FROM usage_turn_binding WHERE operation_id=?",
                                   (head["operation_id"],)), lambda rows: rows == [(head["turn_id"],)])
    [usage] = details(mcp, task, "usage", turn_id=head["turn_id"])["turns"]
    assert usage["business_outcome"] == head["business_outcome"] and usage["answer_attribution"] == attribution
    ledger = _usage_report(lab, task)
    [entry] = [row for row in ledger["records"] + ledger["pending"] if row.get("operation_id") == head["operation_id"]]
    assert entry["turn_id"] == (head["turn_id"] if provider == "agy" else None) and entry["final"] is False
    assert entry["business_outcome"] == head["business_outcome"] and entry["answer_attribution"] == attribution
    with closing(State(lab.root)) as state, state.read() as db:
        operation = OperationRef(provider, task, head["operation_id"])
        [event] = events.current(db, state.state_root_id, operation, at=datetime.now(UTC))
        item = events.reminder_item(db, event)
    assert ref(item) == ref(head) and item["final"] is False
    assert item["business_state"] == "unknown" and item["business_outcome"] == head["business_outcome"]
    assert item["answer_attribution"] == attribution
    assert not lab.peers.events(provider, connection=2)
    if provider == "agy":
        info = mcp.call("info", section="agents", provider=provider)
        assert not any(row["availability"] == "available" for row in info["catalogs"][provider]["combinations"])
    assert mcp.close() == 0


@pytest.mark.parametrize("usage", (True, False))
def test_agy_body_without_a_final_marker_is_unseparated_independently_of_usage(lab, enable_agy, usage):
    _agy_plan(lab, usage=usage)
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")
    end = settled(mcp, receipt["task_id"])
    assert _business(lab, receipt["operation_id"]) == [("unknown", "native_final_message_marker_unavailable")]
    assert end["business_outcome"] == {"state": "unknown", "reason": "native_final_message_marker_unavailable"}
    answer, text = pages(mcp, "result", task_id=receipt["task_id"], turn_id=end["turn_id"])
    assert text == "KITE-ACK" and answer["answer_attribution"]["final_separated"] is False
    assert answer["final"] is False
    assert db_read(lab, "SELECT state FROM v026_settlement") == [("settled" if usage else "unknown",)]


def test_process_text_before_a_tool_does_not_become_a_business_answer(lab):
    start, session = prefix(lab, "kimi")
    commentary = "I will run the check."
    lab.peers.plan("kimi", [
        *start, chunk("kimi", session, commentary),
        update(session, "tool_call", toolCallId="check", kind="read", title="Check", status="completed"),
        native_result("first-prompt", stopReason="end_turn"),
    ])
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch("kimi"), "kimi")
    head = settled(mcp, receipt["task_id"])
    page, text = pages(mcp, "result", task_id=receipt["task_id"], turn_id=head["turn_id"])
    assert text == commentary and page["final"] is False
    assert page["business_outcome"] == {"state": "unknown", "reason": "native_reply_not_observed_after_activity"}
    assert page["answer_attribution"]["final_separated"] is False


@pytest.mark.parametrize(("reason", "expected"), (("completed", "unknown"), ("error", "failed")))
def test_dsh_bound_terminal_updates_original_business_outcome_after_acp_stop(lab, reason, expected):
    session = plan_acp(lab, "dsh", USAGE_PROMPT, answer="single complete reply")
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch("dsh", instruction=USAGE_PROMPT), "dsh")
    task = receipt["task_id"]
    head = settled(mcp, task)
    assert head["business_outcome"]["state"] == "unknown"
    home = Path(lab.env["DSH_HOME"])
    staging = lab.directory / "staged-dsh"
    lab.env["DSH_HOME"] = str(staging)
    try:
        publish_native_usage(lab, "dsh", session)
    finally:
        lab.env["DSH_HOME"] = str(home)
    [path] = (staging / "sessions").glob("*/*/session.v4.jsonl")
    if reason == "error":
        lines = [json.loads(line) for line in path.read_text().splitlines()]
        [terminal] = [line for line in lines if line.get("type") == "turn/end"]
        terminal["data"]["reason"]["kind"] = reason
        path.write_text("".join(json.dumps(line) + "\n" for line in lines))
    target = home / path.relative_to(staging)
    target.parent.mkdir(parents=True, exist_ok=True)
    path.replace(target)
    eventually(lambda: db_read(lab, "SELECT native_turn_json FROM usage_turn_binding WHERE turn_id=?",
                               (head["turn_id"],)), bool)
    observed = eventually(lambda: mcp.call("status", task_id=task),
                          lambda row: row.get("business_outcome", {}).get("state") == expected, timeout=8)
    assert observed["turn_id"] == head["turn_id"] and observed["stop_reason"] == head["stop_reason"]
    page, text = pages(mcp, "result", task_id=task, turn_id=observed["turn_id"])
    assert text == "single complete reply" and page["business_outcome"] == observed["business_outcome"]
    assert not page["final"] and not page["answer_attribution"]["final_separated"]
    assert db_read(lab, "SELECT state,release_basis FROM v026_capacity") == [("released", "native_terminal")]


def test_acp_durable_receipt_reprojection_keeps_original_evidence_store(lab, enable_agy):
    _agy_plan(lab)
    witness = lab.directory / "transient-projection-hit"
    fault = _child_patch(lab, f"""
from pathlib import Path
import sqlite3
from chancery.tasks.projection import Projection

original = Projection.apply
hit = Path({str(witness)!r})
def apply(self, db, member, records, *, task):
    if not hit.exists() and any(row["origin"] == "write_receipt" and row.get("write_status") == "written"
                                for row in records):
        hit.touch()
        raise sqlite3.OperationalError("offline transient prompt receipt projection")
    return original(self, db, member, records, task=task)
Projection.apply = apply
""")
    mcp = lab.serve(env=fault)
    receipt = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")
    end = settled(mcp, receipt["task_id"])
    assert witness.exists()
    assert _business(lab, receipt["operation_id"]), "the reducer replay lost the independent outcome"
    assert db_read(lab, "SELECT state FROM v026_settlement") == [("settled",)]
    assert db_read(lab, "SELECT operation_id FROM v026_confirmed_baseline") == [(receipt["operation_id"],)]
    assert db_read(lab, "SELECT turn_id FROM v026_native_terminal") == [(end["turn_id"],)]
    assert db_read(lab, "SELECT state FROM v026_capacity") == [("released",)]
    assert len(lab.peers.received("agy", method="session/prompt")) == 1


def test_codex_verified_final_remains_business_success_without_settlement(lab):
    text = "Verified final answer"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab, text=text)])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    task = receipt["task_id"]
    head = settled(mcp, task, stop="completed")
    page = eventually(lambda: mcp.call("result", task_id=task, turn_id=head["turn_id"]), lambda row: row["final"])
    assert page["text"] == text and page["answer_attribution"]["state"] == "verified_final"
    assert page["business_outcome"]["state"] == "succeeded"
    assert _business(lab, receipt["operation_id"])[0][0] == "succeeded"
    assert db_read(lab, "SELECT state FROM v026_settlement") == [("pending",)]
    [usage] = details(mcp, task, "usage", turn_id=head["turn_id"])["turns"]
    [pending] = _usage_report(lab, task)["pending"]
    assert pending["operation_id"] == ref(page)["operation_id"]
    for view in (usage, pending):
        assert view["turn_id"] == page["turn_id"] and view["final"] is True
        assert view["business_outcome"] == page["business_outcome"]
        assert view["answer_attribution"] == page["answer_attribution"]


@pytest.mark.parametrize("provider", ("codex", "agy"))
def test_pending_usage_keeps_local_turn_unassigned_until_native_binding(lab, enable_agy, provider):
    if provider == "codex":
        lab.peers.plan("codex", [
            *opening(lab), *turn_steps(before_reply="bind-usage"),
            *final_turn(lab, usage=("usage-first", "usage-first-final")),
        ])
        mcp = connect(lab, codex=True)
        receipt, _ = begin_codex(mcp, lab)
        lab.peers.wait_gate("codex", "bind-usage")
        head = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]),
                          lambda row: row["write_status"] == "written" and row["turn_id"])
        assert db_read(lab, "SELECT native_turn_id FROM codex_task_turn WHERE operation_id=?",
                       (head["operation_id"],)) == [(None,)]
    else:
        _agy_plan(lab)
        release = lab.directory / "collect-original-usage"
        env = _child_patch(lab, f"""
from pathlib import Path
from chancery.usage.collector import Collector

scan_once = Collector.scan_once
def scan_after_release(self):
    if Path({str(release)!r}).exists():
        scan_once(self)
Collector.scan_once = scan_after_release
""")
        mcp = lab.serve(env=env)
        receipt = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")
        head = settled(mcp, receipt["task_id"])
        assert not db_read(lab, "SELECT turn_id FROM usage_turn_binding WHERE operation_id=?", (head["operation_id"],))
    task, turn = head["task_id"], head["turn_id"]
    try:
        ledger = _usage_report(lab, task)
        assert ledger["records"] == []
        [pending] = ledger["pending"]
        assert pending["operation_id"] == receipt["operation_id"] and pending["turn_id"] is None
        assert pending["total_tokens"] is None
        [unbound] = details(mcp, task, "usage")["unbound"]
        assert unbound["operation_id"] == receipt["operation_id"] and unbound["turn_id"] is None
        scoped = details(mcp, task, "usage", turn_id=turn)
        assert scoped["unbound"] == []
        [local] = scoped["turns"]
        assert local["turn_id"] == turn and local["total_tokens"] == "unknown"
        assert local["unknown_limits"] == ["no bound usage record"]
    finally:
        if provider == "codex":
            lab.peers.release("codex", "bind-usage")
        else:
            release.touch()
    eventually(lambda: _usage_report(lab, task), lambda value: any(
        row["turn_id"] == turn and row["reported_settled_tokens"] for row in value["records"]
    ), timeout=8)
    assert mcp.close() == 0


@pytest.mark.parametrize("provider", ("kimi", "dsh", "agy"))
def test_terminal_close_uses_original_session_after_unsent_followup(lab, enable_agy, provider):
    session = _agy_plan(lab) if provider == "agy" else plan_acp(lab, provider, "first", answer="original")
    mcp = lab.serve()
    options = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt = accepted(mcp.dispatch(provider, instruction="first", **options), provider)
    task_id = receipt["task_id"]
    settled(mcp, task_id)
    retired(lab, mcp, task_id)
    lab.peers.plan(provider, [
        *_acp_resume(lab, provider, session),
    ], connection=2)
    followup = accepted(mcp.call("followup", task_id=task_id, request_key="not-sent",
                                 instruction="later", model="absent-fixture-model"), provider)
    end = eventually(lambda: mcp.call("status", task_id=task_id),
                     lambda row: row.get("write_status") == "not_written" and row.get("observation_end_basis"))
    assert end["turn_id"] is None and end["operation_id"] == followup["operation_id"]
    retired(lab, mcp, task_id, epoch=2)
    lab.peers.plan(provider, [
        *_acp_resume(lab, provider, session),
        native_recv("session/close", {"sessionId": session}, capture_id="close"), native_result("close"),
    ], connection=3)

    closed = mcp.call("close", task_id=task_id)
    assert closed["native_close"] in {"pending", "closed"}
    final = eventually(lambda: mcp.call("close", task_id=task_id), lambda row: row.get("native_close") == "closed")
    assert final["replayed"] and final["native_session_closed"] and final["session_close_requested"]
    assert mcp.call("status", task_id=task_id)["native_session_closed"] is True
    assert [call["params"]["sessionId"] for call in lab.peers.received(provider, connection=3, method="session/close")] == [session]
    assert not lab.peers.received(provider, connection=3, method="session/prompt")


def test_retirement_drains_already_received_frames_under_backpressure(lab):
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [
        *startup, chunk("kimi", session, "Read the input"),
        native_result("first-prompt", stopReason="end_turn"), {"gate": "after-terminal"},
        update(session, "usage_update", used=12, size=256), update(session, "usage_update", used=20, size=256),
        {"gate": "keep-process-open"},
    ])
    witness = lab.directory / "retirement-backpressure"
    fault = _child_patch(lab, f"""
from pathlib import Path
from chancery.tasks import controller
controller.NATIVE_QUEUE_LIMIT_COUNT = 1
original = controller.Controller._ready_to_retire
def ready(self):
    if not original(self):
        return False
    with self.condition:
        assert self.condition.wait_for(lambda: self.backpressure_waiters, timeout=1)
    Path({str(witness)!r}).touch()
    return True
controller.Controller._ready_to_retire = ready
""")
    mcp = lab.serve(env=fault)
    receipt = accepted(mcp.dispatch("kimi"), "kimi")
    end = settled(mcp, receipt["task_id"])
    lab.peers.release("kimi", "after-terminal")
    resource = retired(lab, mcp, receipt["task_id"])
    assert witness.exists()
    assert resource["native_queue_shutdown_dropped"] == 0
    assert db_read(lab, "SELECT disposition FROM native_event WHERE turn_id=? AND disposition='late_usage_update'",
                   (end["turn_id"],)) == [("late_usage_update",)] * 2
    [turn] = details(mcp, receipt["task_id"], "turns", turn_id=end["turn_id"])["turns"]
    assert turn["progress"]["context_usage"] == {"used": 20, "size": 256}
