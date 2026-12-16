"""Exercise the original operation through stdio and read its independent evidence."""

from contextlib import closing
import json
from pathlib import Path

import pytest

from chancery.hosts.modeb import delivery_rows, item_for
from chancery.state.generation import open_state as State
from fixtures.hosts.interaction_wire import prefix, update
from tests.contract.mcp_cases import (
    accepted, chunk, db_read, details, eventually, native_recv, native_result, pages, prompt, ref, released_owner, retired, settled,
)
from tests.contract.test_hosts import _child_patch
from tests.fixtures.recorded_usage import USAGE_PROMPT, publish_native_usage
from tests.contract.test_v026_agy_respond import _recorded, _start
from tests.contract.test_v026_native_watch import _watch_argv, _watch_env
from tests.contract.v024_cases import connect, plan_acp
from tests.contract.v024_codex_cases import begin_codex, final_turn, opening
from tests.peers.codex_frames import turn_steps
from tests.peers.control import startup_steps


def _business(lab, operation_id):
    return db_read(lab, """
        SELECT o.business,coalesce(json_extract(o.facts,'$.outcome_basis.reason'),
                                  json_extract(b.terminal_basis,'$.reason'))
        FROM operation o LEFT JOIN turn b ON b.op=o.id WHERE o.operation_id=?
    """, (operation_id,))


def _released(lab, operation_id):
    return db_read(lab, """
        SELECT c.state,c.basis FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?
    """, (operation_id,))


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
    attribution = read["answer_attribution"]
    assert attribution["final"] is False and attribution["reason"] == "native_final_answer_blank"
    if provider != "codex":
        assert attribution["final_separated"] is False and attribution["complete"] is False
    assert _business(lab, receipt["operation_id"])[0][0] == read["business_outcome"] == "unknown"
    assert _released(lab, receipt["operation_id"]) == [("released", "native_terminal")]

    # Reopen through the same public read entry as an observer with no native controller.
    reader = lab.serve()
    previous, text = pages(reader, "result", task_id=task_id, turn_id=head["turn_id"])
    assert text == blank and previous["snapshot_sha256"] == read["snapshot_sha256"]
    assert previous["final"] is False and previous["business_outcome"] == "unknown"
    assert previous["answer_attribution"] == attribution
    [turn] = details(reader, task_id, "turns", turn_id=head["turn_id"])
    assert turn["terminal_kind"] == head["terminal_kind"]
    assert turn["answer_attribution"] == attribution


def _agy_plan(lab, *, usage=True, answer="KITE-ACK", connection=1, before=(), after=()):
    session = "offline-agy-evidence"
    stop = next(frame["message"]["result"] for frame in _recorded("agy-success")
                if "stopReason" in frame["message"].get("result", {}))
    if not usage:
        stop = {"stopReason": stop["stopReason"]}
    lab.peers.plan("agy", [
        *_start(lab, session), native_recv("session/prompt", {"sessionId": session}, capture_id="prompt"),
        *before, chunk("agy", session, answer), *after, native_result("prompt", **stop),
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
def test_cancel_then_resumed_untagged_text_keeps_unknown_business_outcome(lab, enable_agy, provider):
    session = "offline-hot-original"
    startup = _start(lab, session) if provider == "agy" else startup_steps(provider, lab.workspace, session_id=session)
    opening = startup_steps(provider, lab.workspace, session_id=session, resume=True) if provider != "agy" else [
        *_acp_resume(lab, provider, session), *_start(lab, session)[4:],
    ]
    text = "Checking. KITE-ACK"
    boundary = update(session, "tool_call", toolCallId="new-check", kind="read", title="Check", status="completed")
    usage = next(frame["message"]["result"] for frame in _recorded("agy-success")
                 if "stopReason" in frame["message"].get("result", {})) if provider == "agy" else {"stopReason": "end_turn"}
    lab.peers.plan(provider, [
        *startup, prompt(session, "cancelled"),
        native_recv("session/cancel", {"sessionId": session}),
        native_result("cancelled", stopReason="cancelled"),
    ])
    lab.peers.plan(provider, [
        *opening, prompt(session, "next"), chunk("kimi", session, "Checking. "), boundary,
        chunk("kimi", session, "KITE-ACK"), native_result("next", **usage),
    ], connection=2)
    host = "dsh" if provider == "kimi" else "kimi"
    mcp = lab.serve(client_name={"dsh": "dsh-mcp-client", "kimi": "kimi-code"}[host])
    selection = {"model": "gemini-4-neon"} if provider == "agy" else {}
    task = accepted(mcp.dispatch(provider, **selection), provider)["task_id"]
    lab.peers.wait_for(provider, lambda row: row["event"] == "recv" and row["message"].get("method") == "session/prompt")
    assert mcp.call("cancel", task_id=task)["write_status"] == "written"
    first = settled(mcp, task, stop="cancelled")
    retired(lab, mcp, task)
    next_round = accepted(mcp.call("followup", task_id=task, request_key="next", instruction="Next answer"), provider)
    head = settled(mcp, task)
    assert head["operation_id"] == next_round["operation_id"] and head["turn_id"] != first["turn_id"]
    assert _business(lab, head["operation_id"]) == [("unknown", "multiple_native_messages")]
    assert head["business_outcome"] == "unknown" and not head["final"]
    attribution = head["answer_attribution"]
    assert attribution["reason"] == "multiple_native_messages" and not attribution["final_separated"]
    page, body = pages(mcp, "result", task_id=task, turn_id=head["turn_id"], limit=4)
    assert body == text and page["final"] is False and page["answer_attribution"] == attribution
    old, new = details(mcp, task, "turns", turn_id=head["turn_id"])
    assert ref(old) == ref(first) and ref(new) == ref(head)
    assert old["native_session_id"] == new["native_session_id"] == session
    assert new["answer_attribution"] == attribution
    [done] = mcp.call("wait", tasks=[ref(head)], seconds=0)["completed"]
    [listed] = mcp.call("tasks", provider=provider)["tasks"]
    assert all(view["business_outcome"] == "unknown" and not view["final"] for view in (done, listed))
    usage_view = details(mcp, task, "usage", turn_id=head["turn_id"])
    assert usage_view["business_outcome"] == "unknown" and usage_view["answer_attribution"] == attribution
    ledger = _usage_report(lab, task)
    [entry] = [row for row in ledger["records"] + ledger["pending"] if row.get("operation_id") == head["operation_id"]]
    assert entry["turn_id"] == head["turn_id"] and entry["final"] is False
    assert entry["business_outcome"] == "unknown" and entry["answer_attribution"] == attribution
    watch = lab.cli(*_watch_argv(next_round)[1:], env=_watch_env(host, f"original-{host}-session"))
    assert watch.returncode == 0, watch.stderr
    notice = json.loads(watch.stdout)
    readback = mcp.call("wait", **notice["read"]["arguments"])
    with closing(State(lab.root)) as state, state.read() as db:
        [row] = delivery_rows(db, notice=readback["notification_id"])
        item = item_for(row)
    assert ref(item) == ref(head) and item["final"] is False
    assert item["state"] == "unknown" and item["answer_attribution"] == attribution
    assert not lab.peers.events(provider, connection=3)
    if provider == "agy":
        info = mcp.call("info", section="agents", provider=provider)
        assert not any(row["availability"] == "available" for row in info["catalogs"]["agy"]["combinations"])
    assert mcp.close() == 0


@pytest.mark.parametrize("usage", (True, False))
def test_agy_body_without_a_final_marker_is_unseparated_independently_of_usage(lab, enable_agy, usage):
    session = "offline-agy-evidence"
    _agy_plan(lab, usage=usage, before=(
        chunk("agy", session, "Checking. "),
        update(session, "tool_call", toolCallId="check", kind="read", title="Check", status="completed"),
    ))
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")
    end = settled(mcp, receipt["task_id"])
    assert _business(lab, receipt["operation_id"]) == [("unknown", "multiple_native_messages")]
    assert end["business_outcome"] == "unknown"
    answer, text = pages(mcp, "result", task_id=receipt["task_id"], turn_id=end["turn_id"])
    assert text == "Checking. KITE-ACK" and answer["answer_attribution"]["final_separated"] is False
    assert answer["final"] is False
    usage_view = details(mcp, receipt["task_id"], "usage", turn_id=end["turn_id"])
    assert usage_view["state"] == ("settled" if usage else "pending")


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
    assert page["business_outcome"] == "unknown"
    assert page["answer_attribution"]["reason"] == "native_reply_not_observed_after_activity"
    assert page["answer_attribution"]["final_separated"] is False


@pytest.mark.parametrize(("reason", "expected"), (("completed", "unknown"), ("error", "failed")))
def test_dsh_bound_terminal_updates_original_business_outcome_after_acp_stop(lab, reason, expected):
    session = plan_acp(lab, "dsh", USAGE_PROMPT, answer="single complete reply")
    release = lab.directory / "publish-staged-usage"
    env = _child_patch(lab, f"""
from pathlib import Path
from chancery.usage.collector import Collector
original = Collector.scan_once
def staged(self):
    if Path({str(release)!r}).exists():
        return original(self)
    return .02
Collector.scan_once = staged
""")
    mcp = lab.serve(env=env)
    receipt = accepted(mcp.dispatch("dsh", instruction=USAGE_PROMPT), "dsh")
    task = receipt["task_id"]
    head = settled(mcp, task)
    assert head["business_outcome"] == "succeeded"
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
    release.touch()
    eventually(lambda: _usage_report(lab, task)["records"],
               lambda rows: rows and rows[0]["turn_id"] == head["turn_id"])
    observed = mcp.call("status", task_id=task)
    assert observed["business_outcome"] == ("failed" if reason == "error" else "succeeded")
    assert observed["turn_id"] == head["turn_id"] and observed["stop_reason"] == head["stop_reason"]
    page, text = pages(mcp, "result", task_id=task, turn_id=observed["turn_id"])
    assert text == "single complete reply" and page["business_outcome"] == observed["business_outcome"]
    assert page["final"] is True and page["answer_attribution"] == head["answer_attribution"]
    assert _released(lab, receipt["operation_id"]) == [("released", "native_terminal")]


def test_acp_durable_receipt_reprojection_keeps_original_evidence_store(lab, enable_agy):
    _agy_plan(lab)
    witness = lab.directory / "transient-projection-hit"
    fault = _child_patch(lab, f"""
from pathlib import Path
import sqlite3
from chancery.state.modeb_store import ModeBTransaction
original = ModeBTransaction.record_turn_summary
hit = Path({str(witness)!r})
def save(self, op, binding, **fields):
    if fields["progress"]["phase"] == "completed" and not hit.exists():
        hit.touch()
        error = sqlite3.OperationalError("offline transient terminal projection")
        error.sqlite_errorcode = sqlite3.SQLITE_BUSY
        raise error
    return original(self, op, binding, **fields)
ModeBTransaction.record_turn_summary = save
""")
    mcp = lab.serve(env=fault)
    receipt = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")
    end = settled(mcp, receipt["task_id"])
    assert witness.exists()
    assert _business(lab, receipt["operation_id"])[0][0] == "succeeded"
    usage = details(mcp, end["task_id"], "usage", turn_id=end["turn_id"])
    assert usage["state"] == "settled" and len(usage["units"]) == 1
    assert end["configuration"]["effective"]["model"]["native_ref"]["operation_id"] == receipt["operation_id"]
    assert len(end["terminal_basis"]["sha256"]) == 64
    assert _released(lab, receipt["operation_id"]) == [("released", "native_terminal")]
    assert len(lab.peers.received("agy", method="session/prompt")) == 1


def test_codex_verified_final_remains_business_success_without_settlement(lab):
    text = "Verified final answer"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab, text=text)])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    task = receipt["task_id"]
    head = settled(mcp, task, stop="completed")
    page = eventually(lambda: mcp.call("result", task_id=task, turn_id=head["turn_id"]), lambda row: row["final"])
    assert page["text"] == text and page["answer_attribution"]["final"] is True
    assert page["business_outcome"] == "succeeded"
    assert _business(lab, receipt["operation_id"])[0][0] == "succeeded"
    usage = details(mcp, task, "usage", turn_id=head["turn_id"])
    [pending] = _usage_report(lab, task)["pending"]
    assert usage["state"] == pending["state"] == "pending"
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
        [binding] = details(mcp, receipt["task_id"], "turns")
        assert binding["native_turn_id"] is None
        gate = "bind-usage"
    else:
        gate = "bind-usage"
        _agy_plan(lab, before=({"gate": gate},))
        mcp = lab.serve()
        receipt = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")
        lab.peers.wait_gate("agy", gate)
        head = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]), lambda row: row["turn_id"])
    task, turn = head["task_id"], head["turn_id"]
    try:
        ledger = _usage_report(lab, task)
        assert ledger["records"] == []
        scoped = details(mcp, task, "usage", turn_id=turn)
        assert scoped["state"] == "pending" and scoped["turn_id"] == turn
        assert scoped["units"] == [] and scoped["parts"] == {}
    finally:
        lab.peers.release(provider, gate)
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
    first = settled(mcp, task_id)
    retired(lab, mcp, task_id)
    lab.peers.plan(provider, [*_acp_resume(lab, provider, session)], connection=2)
    followup = accepted(mcp.call("followup", task_id=task_id, request_key="not-sent",
                                 instruction="later", model="absent-fixture-model"), provider)
    end = eventually(lambda: mcp.call("status", task_id=task_id),
                     lambda row: row.get("write_status") == "not_written" and row.get("observation_end_basis"))
    assert end["turn_id"] is None and end["operation_id"] == followup["operation_id"]
    eventually(lambda: released_owner(lab, task_id, 2), bool)
    old, current = details(mcp, task_id, "turns")
    assert ref(old) == ref(first) and old["native_session_id"] == session
    assert ref(current) == ref(end) and current["native_session_id"] is None
    if provider == "dsh":
        lab.peers.plan(provider, [
            *_acp_resume(lab, provider, session),
            native_recv("session/close", {"sessionId": session}, capture_id="close"), native_result("close"),
        ], connection=3)

    closed = mcp.call("close", task_id=task_id)
    assert closed.get("task_closed") and not closed["replayed"], closed
    replay = mcp.call("close", task_id=task_id)
    assert replay["replayed"] and replay["task_closed"] and replay["operation_id"] == end["operation_id"]
    assert replay["native_session_closed"] is (provider == "dsh")
    if provider == "dsh":
        assert replay["action_id"] == closed["action_id"] and replay["native_close"] == "closed"
        assert [call["params"]["sessionId"] for call in lab.peers.received(
            provider, connection=3, method="session/close")] == [session]
        assert not lab.peers.received(provider, connection=3, method="session/prompt")
    else:
        assert replay["native_close"] == "unconfirmed" and not lab.peers.events(provider, connection=3)


def test_retirement_drains_already_received_frames_under_backpressure(lab):
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [
        *startup, chunk("kimi", session, "Read the input"),
        native_result("first-prompt", stopReason="end_turn"),
        update(session, "usage_update", used=12, size=256), update(session, "usage_update", used=20, size=256),
        {"gate": "keep-process-open"},
    ])
    witness = lab.directory / "retirement-backpressure"
    fault = _child_patch(lab, f"""
from pathlib import Path
from chancery.native import modeb
from chancery.tasks.modeb_controller import ModeBController
modeb.RECEIVE_ITEMS = 3
terminal = ModeBController._acp_terminal
receive = ModeBController._acp_receive
witness = Path({str(witness)!r})
def barrier(self, *args):
    with self.native.condition:
        assert self.native.condition.wait_for(lambda: self.native.items == modeb.RECEIVE_ITEMS, timeout=2)
    return terminal(self, *args)
def watch(self, seq, raw, frame):
    receive(self, seq, raw, frame)
    update = frame.get("params", {{}}).get("update", {{}})
    if update.get("sessionUpdate") == "usage_update" and self.current.operation_id in self._terminal:
        with witness.open("a") as stream:
            stream.write(str(update["used"]) + "\\n")
ModeBController._acp_terminal = barrier
ModeBController._acp_receive = watch
""")
    mcp = lab.serve(env=fault)
    receipt = accepted(mcp.dispatch("kimi"), "kimi")
    end = settled(mcp, receipt["task_id"])
    resource = retired(lab, mcp, receipt["task_id"])
    assert witness.read_text().splitlines() == ["12", "20"]
    assert resource["retirement"]["cleanup"]["resources_released"] is True
    assert pages(mcp, "result", task_id=end["task_id"], turn_id=end["turn_id"])[1] == "Read the input"
    usage = details(mcp, receipt["task_id"], "usage", turn_id=end["turn_id"])
    assert usage["parts"] == {}
