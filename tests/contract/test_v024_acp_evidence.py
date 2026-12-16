"""Kimi and DeepSeek Harness evidence through MCP and scripted ACP peers."""

import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path

import pytest

from tests.fixtures.hosts.interaction_wire import wire_digest

from fixtures.hosts.interaction_wire import callback, original_options, reply, selected, update, waiting
from mcp_cases import (
    accepted, chunk, db_read, details, eventually, native_recv, native_result, native_session, pages, peer_done,
    plan_acp_resume, prompt, ref, retired, settled,
)
from peers.control import startup_steps
from test_hosts import _child_patch
from test_recovery import FaultCut
from v024_cases import assert_committed_admission, connect, leave_original_process_unverified, paused_startup_recovery
from v024_faults import NativeTrace


pytestmark = pytest.mark.v024("b")


def _original_callback(lab, origin, request_id, expected):
    [(seq, raw, digest, conn, rpc)] = db_read(lab, """
        SELECT i.seq,i.body,i.sha,i.conn,i.rpc FROM interaction i
        JOIN operation o ON o.id=i.op JOIN turn b ON b.op=i.op JOIN task t ON t.id=o.task
        WHERE t.task_id=? AND o.operation_id=? AND b.turn_id=? AND i.request_id=? AND i.part='request'
    """, (origin["task_id"], origin["operation_id"], origin["turn_id"], request_id))
    assert json.loads(raw) == {"jsonrpc": "2.0", **expected}
    assert json.loads(rpc) == expected["id"] and type(json.loads(rpc)) is type(expected["id"])
    assert digest.hex() == wire_digest(expected) and hashlib.sha256(raw).digest() == digest
    return conn, f"receive:{seq}:{digest.hex()}"




def _start_evidence(lab, head, frame, *, connection):
    evidence = head["native_start_evidence"]
    update = frame.get("params", {}).get("update")
    assert evidence["kind"] == (update["sessionUpdate"] if update else frame["method"])
    record = evidence["native_record_ref"]
    assert record["connection_id"] == connection and record["sha256"] == wire_digest(frame)
    assert record["sequence"] > 0
    return evidence


def _observations(mcp, head, bucket, *, dsh_progress=False):
    task = head["task_id"]
    single = mcp.call("wait", task_id=task, seconds=0)
    batch = mcp.call("wait", tasks=[ref(head)], seconds=0)
    [item] = batch[bucket]
    assert ref(single) == ref(item) == ref(head)
    assert single["wait_timed_out"] is (bucket == "in_flight")
    assert batch["wait_timed_out"] is (bucket == "in_flight")
    for field in ("acceptance", "native_prompt_send_unknown", "state", "prompt_terminal", "terminal_kind",
                  "stop_reason", "final"):
        assert single[field] == item[field] == head[field], field
    if bucket == "unknown":
        assert single["observation_end_basis"] == item["observation_end_basis"] == head["observation_end_basis"]
        assert item["observation_ended"] is True and not item["prompt_terminal"]
    return [head, single, item]


def _write_and_evidence(observations, status, evidence):
    for item in observations:
        assert item["write_status"] == status, item
        assert item["native_start_evidence"] == evidence, item


def _sent_messages(lab, provider, *, connection=1):
    return [event["message"] for event in lab.peers.events(provider, connection=connection)
            if event["event"] == "send"]


def _read_turn(mcp, head):
    [row] = [row for row in details(mcp, head["task_id"], "turns", turn_id=head["turn_id"])
             if row["turn_id"] == head["turn_id"]]
    assert ref(row) == ref(head)
    return row


def _prompt_action(mcp, head):
    [action] = [item for item in details(mcp, head["task_id"], "actions", turn_id=head["turn_id"])
                if item["kind"] == "prompt"]
    return action


def _tagged_chunk(session, text, message_id):
    return update(session, "agent_message_chunk", messageId=message_id, content={"type": "text", "text": text})


def _write_cut(lab, match, prefix_bytes):
    witness = lab.directory / "write-witness.json"
    release = lab.directory / "end-write"
    config = {"match": match, "prefix_bytes": prefix_bytes, "witness": str(witness), "release": str(release)}
    env = {
        "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "fixtures" / "v024_acp"),
        "CHANCERY_V024_ACP_CUT": json.dumps(config),
    }

    def check():
        cut = json.loads(witness.read_bytes())
        assert cut["written"] == prefix_bytes
        assert all(cut["frame"][field] == value for field, value in match.items())

    lab.fault_checks.append((check, lambda: [] if witness.exists() else ["ACP 写入切点"]))
    return env, witness, release


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_acp_local_acceptance_complete_write_opening_and_original_terminal(lab, provider):
    session = native_session(provider)
    first_text = "原轮首段🙂"
    full_text = first_text + "原轮末段🙂" * 1600
    first = chunk(provider, session, first_text)
    startup = startup_steps(provider, lab.workspace, session_id=session)
    lab.peers.plan(provider, [startup[0], {"gate": "before-initialize"}, *startup[1:],
                            prompt(session, "original"), {"gate": "before-activity"},
                            first, {"gate": "before-tail"}, chunk(provider, session, full_text[len(first_text):]),
                            native_result("original", stopReason="end_turn")])
    trace = NativeTrace(lab, launch=provider)
    mcp = connect(lab, env=trace.env)
    initial = accepted(mcp.dispatch(provider), provider)
    task = initial["task_id"]
    trace.wait("before-launch")
    assert not trace.events("process-start") and not lab.peers.events(provider)
    assert_committed_admission(lab, initial)
    local = mcp.call("status", task_id=task)
    assert ref(local) == ref(initial)
    assert local["state"] == "starting" and local["turn_id"] is None
    assert local["acceptance"] == "accepted"
    assert not local["attached"] and not local["prompt_terminal"]
    assert db_read(lab, """SELECT c.class FROM call_audit c JOIN operation o ON o.id=c.op
                           WHERE o.operation_id=? AND c.tool='dispatch'""", (local["operation_id"],)) == [("mutation",)]
    early_replay = mcp.dispatch(provider)
    assert early_replay["replayed"] and ref(early_replay) == ref(local)
    assert early_replay["acceptance"] == local["acceptance"]
    assert not lab.peers.received(provider, method="session/prompt")
    local_reads = _observations(mcp, local, "in_flight")
    trace.release("before-launch")
    lab.peers.wait_gate(provider, "before-initialize")
    lab.peers.release(provider, "before-initialize")

    lab.peers.wait_gate(provider, "before-activity")
    live = eventually(lambda: mcp.call("status", task_id=task),
                      lambda value: value["write_status"] == "written")
    assert live["attached"] and live["state"] == "running" and live["answer_characters"] == 0
    assert not live["prompt_terminal"]
    live_reads = _observations(mcp, live, "in_flight")
    assert _prompt_action(mcp, live)["phase"] == "sent"
    lab.peers.release(provider, "before-activity")

    lab.peers.wait_gate(provider, "before-tail")
    opened = eventually(lambda: mcp.call("status", task_id=task),
                        lambda value: value["answer_characters"] == len(first_text))
    assert not opened["prompt_terminal"] and ref(opened) == ref(live)
    opened_reads = _observations(mcp, opened, "in_flight", dsh_progress=provider == "dsh")
    lab.peers.release(provider, "before-tail")

    terminal = settled(mcp, task)
    assert ref(terminal) == ref(opened)
    assert terminal["state"] == "completed"
    assert terminal["final"] and terminal["answer_characters"] == len(full_text)
    assert terminal["business_outcome"] == "succeeded"
    assert terminal["answer_attribution"]["final_separated"]
    terminal_reads = _observations(mcp, terminal, "completed")
    turn = _read_turn(mcp, terminal)
    [request] = lab.peers.received(provider, method="session/prompt")
    assert turn["native_session_id"] == session and turn["prompt_rpc_id"] == request["id"]
    stop = terminal["terminal_basis"]
    assert stop["sha256"] == wire_digest({"result": {"stopReason": "end_turn"}, "id": request["id"]})
    assert stop["source_ref"]["connection_id"] == turn["connection_id"]
    page, answer = pages(mcp, "result", task_id=task, turn_id=terminal["turn_id"], limit=2048)
    assert answer == full_text and ref(page) == ref(terminal)
    original = _prompt_action(mcp, terminal)
    assert original["phase"] == "sent" and original["attempt"] == 1
    replay = mcp.dispatch(provider)
    assert replay["replayed"] and ref(replay) == ref(terminal)
    assert lab.peers.received(provider, method="session/prompt") == [request]
    assert not lab.peers.events(provider, connection=2)

    _write_and_evidence(local_reads, "not_started", None)
    _write_and_evidence(live_reads, "written", None)
    evidence = _start_evidence(lab, opened, first["send"], connection=turn["connection_id"])
    assert evidence["native_record_ref"]["sequence"] < stop["sequence"]
    _write_and_evidence(opened_reads + terminal_reads, "written", evidence)


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
@pytest.mark.parametrize("activity", [False, True], ids=["before-opening", "after-opening"])
def test_acp_disconnect_preserves_last_observed_original_round(lab, provider, activity):
    session = native_session(provider)
    body = "native partial answer"
    first = chunk(provider, session, body)
    lab.peers.plan(provider, [*startup_steps(provider, lab.workspace, session_id=session),
                            prompt(session, "original"), *([first] if activity else []),
                            {"gate": "before-disconnect"}, {"exit": 17, "fault": "acp-disconnect"}])
    owner = connect(lab)
    initial = accepted(owner.dispatch(provider), provider)
    task = initial["task_id"]
    lab.peers.wait_gate(provider, "before-disconnect")
    active = eventually(lambda: owner.call("status", task_id=task),
                        lambda head: head["write_status"] == "written"
                        and head["answer_characters"] == (len(body) if activity else 0))
    assert active["state"] == "running" and not active["prompt_terminal"]
    timeout = owner.call("wait", tasks=[ref(active)], seconds=.01)
    assert timeout["wait_timed_out"] and ref(timeout["in_flight"][0]) == ref(active)
    # A connection break alone leaves this older turn without process evidence.
    leave_original_process_unverified(lab, active)

    lab.peers.release(provider, "before-disconnect")
    ended = eventually(lambda: owner.call("status", task_id=task), lambda head: head.get("observation_end_basis"))
    assert ref(ended) == ref(active) and not ended["attached"]
    assert ended["observation_end_basis"]["reason"] == "native_connection_lost"
    assert not ended["prompt_terminal"] and not ended["final"] and ended["stop_reason"] is None
    assert ended["terminal_kind"] is None
    ended_reads = _observations(owner, ended, "unknown")
    turn = _read_turn(owner, ended)
    assert turn["native_session_id"] == session and not turn["terminal_kind"]

    owner.close()
    reader = connect(lab)
    after = reader.call("status", task_id=task)
    after_reads = _observations(reader, after, "unknown")
    replay = reader.dispatch(provider)
    assert replay["replayed"] and ref(replay) == ref(ended)
    assert replay["write_status"] == "written"
    page = reader.call("result", task_id=task, turn_id=active["turn_id"])
    answer = page["text"]
    assert ref(page) == ref(active) and answer == (body if activity else "")
    assert not after["prompt_terminal"] and after["observation_end_basis"] == ended["observation_end_basis"]
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert not lab.peers.events(provider, connection=2)

    evidence = _start_evidence(lab, active, first["send"], connection=turn["connection_id"]) if activity else None
    _write_and_evidence([active, *ended_reads, *after_reads], "written", evidence)


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
@pytest.mark.parametrize("prefix_bytes", [0, 19], ids=["zero-bytes", "partial-frame"])
def test_acp_failed_prompt_write_keeps_exact_byte_boundary_and_never_replays(lab, provider, prefix_bytes):
    env, witness, release = _write_cut(lab, {"method": "session/prompt"}, prefix_bytes)
    session = native_session(provider)
    lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session))
    mcp = connect(lab, env=env)
    try:
        initial = accepted(mcp.dispatch(provider), provider)
        task = initial["task_id"]
        eventually(witness.exists, bool)
        cut = json.loads(witness.read_bytes())
        assert cut["written"] == prefix_bytes and cut["frame"]["params"]["sessionId"] == session
        assert not lab.peers.received(provider, method="session/prompt")
        [attempt] = db_read(lab, "SELECT o.operation_id,a.phase FROM action a JOIN operation o ON o.id=a.op WHERE a.kind='prompt'")
        assert attempt == (initial["operation_id"], "attempting")
        observer = connect(lab)
        sending = observer.call("status", task_id=task)
        assert sending["operation_id"] == initial["operation_id"]
        assert sending["write_status"] == "unknown" and not sending["prompt_terminal"]
        assert observer.close() == 0
    finally:
        release.touch()
    head = eventually(lambda: mcp.call("status", task_id=task), lambda item: item.get("observation_end_basis"))
    assert head["operation_id"] == initial["operation_id"] and head["turn_id"]
    assert not head["prompt_terminal"] and head["terminal_kind"] is None and head["stop_reason"] is None
    expected_status = "unknown" if prefix_bytes else "not_written"
    expected_acceptance = "native_prompt_send_unknown" if prefix_bytes else "prompt_not_sent"
    assert head["acceptance"] == expected_acceptance and head["native_prompt_send_unknown"] is bool(prefix_bytes)
    observed = _observations(mcp, head, "unknown" if prefix_bytes else "completed")
    action = _prompt_action(mcp, head)
    assert action["phase"] == ("unknown" if prefix_bytes else "not_sent")
    from chancery.state.modeb_store import action_attempts

    [(saved,)] = db_read(lab, "SELECT receipt FROM action WHERE action_id=?", (action["action_id"],))
    [attempt] = action_attempts(saved)
    assert attempt["phase"] == action["phase"] and attempt.get("bytes_written") == (None if prefix_bytes else 0)
    retried = mcp.dispatch(provider)
    assert retried["replayed"] and ref(retried) == ref(head) and retried["acceptance"] == expected_acceptance
    mcp.close()
    if prefix_bytes:
        raw = lab.peers.wait_for(provider, lambda event: event["event"] == "recv_raw")
        assert raw["data"].encode().hex() == cut["prefix_hex"]
    else:
        lab.peers.wait_for(provider, lambda event: event["event"] == "eof")
        assert not any(event["event"] == "recv_raw" for event in lab.peers.events(provider))
    assert not lab.peers.received(provider, method="session/prompt")
    assert not lab.peers.events(provider, connection=2)

    _write_and_evidence(observed, expected_status, None)


def test_dsh_close_timeout_preserves_local_basis_and_accepts_late_original_reply(lab):
    session = native_session("dsh")
    env = _child_patch(lab, """
from chancery.native.modeb import ACPConnection

original_rpc = ACPConnection.rpc
def with_timeout(self, method, *args, **kwargs):
    if method == "session/close":
        self.deadline = .25
    return original_rpc(self, method, *args, **kwargs)
ACPConnection.rpc = with_timeout
""")
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session),
        prompt(session, "original"), native_result("original", stopReason="end_turn"),
    ])
    plan_acp_resume(lab, "dsh", session, [
        native_recv("session/close", {"sessionId": session}, capture_id="close"),
        {"gate": "before-close-reply"}, native_result("close"),
    ])
    mcp = connect(lab, env=env)
    receipt = accepted(mcp.dispatch("dsh"), "dsh")
    task = receipt["task_id"]
    first = settled(mcp, task)
    retired(lab, mcp, task)
    action = mcp.call("close", task_id=task)
    lab.peers.wait_gate("dsh", "before-close-reply", connection=2)
    closing = mcp.call("status", task_id=task)
    assert closing["task_closed"] and not closing["native_session_closed"]
    [receipt] = [item for item in details(mcp, task, "actions") if item["kind"] == "close"]
    assert receipt["phase"] == "sent" and receipt["action_id"] == action["action_id"]
    assert receipt["native_receipt"]["basis"] == "native_rpc_timeout"
    waited = mcp.call("wait", task_id=task, seconds=0)
    assert ref(closing) == ref(waited) == ref(first)
    assert waited["prompt_terminal"] and waited["stop_reason"] == "end_turn" and not waited["native_session_closed"]
    replay = mcp.call("close", task_id=task)
    assert replay["replayed"] and replay["action_id"] == action["action_id"]
    lab.peers.release("dsh", "before-close-reply", connection=2)
    closed = eventually(lambda: mcp.call("status", task_id=task), lambda head: head["native_session_closed"])
    assert closed["state"] == "closed" and ref(closed) == ref(first)
    assert closed["prompt_terminal"] and closed["stop_reason"] == "end_turn"
    assert mcp.close() == 0
    assert not lab.peers.received("dsh", method="session/close")
    assert len(lab.peers.received("dsh", connection=2, method="session/close")) == 1


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_acp_lost_write_receipt_remains_unknown_despite_full_peer_receipt(lab, provider):
    cut = FaultCut(lab)
    session = native_session(provider)
    lab.peers.plan(provider, [*startup_steps(provider, lab.workspace, session_id=session),
                            prompt(session, "original"), {"gate": "prompt-observed"}])
    owner = connect(lab, env=cut.env)
    cut.arm("after_prompt_write")
    initial = owner.begin_call("dispatch", provider=provider, workspace=str(lab.workspace),
                               instruction="offline prompt", request_key="first")
    lab.peers.wait_gate(provider, "prompt-observed")
    witness = cut.check(owner.process, "after_prompt_write")
    [sent] = lab.peers.received(provider, method="session/prompt")
    assert witness["native_id"] == sent["id"] and sent["params"]["sessionId"] == session
    with pytest.raises(AssertionError, match="MCP stdout closed"):
        # A crash can overtake the acceptance reply. Drain it if it already reached stdout.
        while True:
            reply = owner.receive()
            assert reply["id"] == initial

    with paused_startup_recovery(lab) as (env, paused):
        reader = connect(lab, env=env)
        paused()
        replay = reader.dispatch(provider)
        assert replay["replayed"] and replay["native_prompt_send_unknown"]
        assert replay["acceptance"] == "native_prompt_send_unknown"
        task_view = reader.call("status", task_id=replay["task_id"])
        assert task_view["write_status"] == "unknown" and ref(task_view) == ref(replay)
        assert task_view["observation_ended"] and not task_view["attached"]
        assert not task_view["prompt_terminal"]
    task = replay["task_id"]
    head = eventually(lambda: reader.call("status", task_id=task), lambda item: item.get("observation_end_basis"))
    assert ref(replay) == ref(head) and head["acceptance"] == "native_prompt_send_unknown"
    assert not head["prompt_terminal"] and not head["final"] and head["terminal_kind"] is None
    observed = _observations(reader, head, "unknown")
    eventually(lambda: _prompt_action(reader, head)["phase"], lambda phase: phase == "unknown")
    assert lab.peers.received(provider, method="session/prompt") == [sent]
    assert not lab.peers.events(provider, connection=2)
    _write_and_evidence(observed, "unknown", None)


def test_kimi_followup_ignores_late_and_unbound_evidence_until_same_round_terminal(lab):
    provider = "kimi"
    session = native_session(provider)
    first = _tagged_chunk(session, "original answer", "first-message")
    unlabelled = "unlabelled text received after followup write"
    wrong_session = _tagged_chunk("foreign-session", "foreign answer", "foreign-message")
    previous_message = _tagged_chunk(session, "earlier round's tagged tail", "first-message")
    old_tool = update(session, "tool_call", toolCallId="old-tool", title="Inspect", status="pending")
    late_tool = update(session, "tool_call_update", toolCallId="old-tool", status="completed")
    zero = chunk(provider, session, "")
    usage = update(session, "usage_update", used=3, size=9)
    lab.peers.plan(provider, [
        *startup_steps(provider, lab.workspace, session_id=session),
        prompt(session, "old"), first, old_tool, native_result("old", stopReason="end_turn"),
    ])
    plan_acp_resume(lab, provider, session, [
        prompt(session, "new"), {**wrong_session, "fault": "unrelated-native-session"},
        {**previous_message, "fault": "previous-round-text"}, {**late_tool, "fault": "late-tool-update"},
        zero, usage,
        chunk(provider, session, unlabelled), {"gate": "before-followup-terminal"},
        native_result("new", stopReason="end_turn"),
    ])
    mcp = connect(lab)
    original = accepted(mcp.dispatch(provider), provider)
    task = original["task_id"]
    first_head = settled(mcp, task)
    first_turn = _read_turn(mcp, first_head)
    initial = accepted(mcp.call("followup", task_id=task, request_key="next", instruction="next prompt"), provider)
    assert initial["acceptance"] == "accepted"
    lab.peers.wait_gate(provider, "before-followup-terminal", connection=2)
    active = eventually(lambda: mcp.call("status", task_id=task),
                        lambda head: head["operation_id"] == initial["operation_id"]
                        and head["answer_characters"] == len(unlabelled))
    assert not active["prompt_terminal"] and active["turn_id"] != first_head["turn_id"]
    active_reads = _observations(mcp, active, "in_flight")
    lab.peers.release(provider, "before-followup-terminal", connection=2)
    final = settled(mcp, task)
    turn = _read_turn(mcp, final)
    assert turn["connection_id"] != first_turn["connection_id"] and turn["native_session_id"] == session
    assert turn["turn_id"] != first_head["turn_id"] and turn["operation_id"] != first_head["operation_id"]
    assert pages(mcp, "result", task_id=task, turn_id=final["turn_id"])[1] == unlabelled
    assert pages(mcp, "result", task_id=task, turn_id=first_head["turn_id"])[1] == "original answer"
    [historical] = mcp.call("wait", tasks=[ref(first_head)], seconds=0)["completed"]
    assert ref(historical) == ref(first_head)
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert len(lab.peers.received(provider, connection=2, method="session/prompt")) == 1

    old_evidence = _start_evidence(lab, first_head, first["send"], connection=first_turn["connection_id"])
    _write_and_evidence([historical], "written", old_evidence)
    new_evidence = _start_evidence(lab, final, chunk(provider, session, unlabelled)["send"],
                                  connection=turn["connection_id"])
    _write_and_evidence(active_reads, "written", new_evidence)
    assert new_evidence != old_evidence


def test_kimi_unassigned_text_keeps_the_first_original_reference(lab):
    provider = "kimi"
    session = native_session(provider)
    fragments = ("unassigned first frame", "unassigned second frame")
    env = _child_patch(lab, f"""
from chancery.tasks.modeb_controller import ModeBController
observe = ModeBController._acp_receive

def overlap(self, seq, raw, frame):
    text = frame.get("params", {{}}).get("update", {{}}).get("content", {{}}).get("text")
    if text not in {fragments!r}:
        return observe(self, seq, raw, frame)
    original = self._acp_sent
    self._acp_sent = False
    try:
        return observe(self, seq, raw, frame)
    finally:
        self._acp_sent = original

ModeBController._acp_receive = overlap
""")
    first_fragment, second_fragment = (chunk(provider, session, text) for text in fragments)
    lab.peers.plan(provider, [
        *startup_steps(provider, lab.workspace, session_id=session),
        prompt(session, "old"), _tagged_chunk(session, "confirmed old answer", "old-item"),
        native_result("old", stopReason="end_turn"),
    ])
    plan_acp_resume(lab, provider, session, [
        prompt(session, "new"), {**first_fragment, "fault": "first-unassigned-text"},
        {**second_fragment, "fault": "second-unassigned-text"},
        {"gate": "before-new-terminal"}, native_result("new", stopReason="end_turn"),
    ])
    mcp = connect(lab, env=env)
    receipt = accepted(mcp.dispatch(provider), provider)
    task = receipt["task_id"]
    old = settled(mcp, task)
    followup = accepted(mcp.call("followup", task_id=task, request_key="without-prior-observation",
                                 instruction="next prompt"), provider)
    lab.peers.wait_gate(provider, "before-new-terminal", connection=2)
    head = eventually(lambda: mcp.call("status", task_id=task),
                      lambda item: item.get("answer_attribution", {}).get("state"))
    attribution = head["answer_attribution"]
    assert head["operation_id"] == followup["operation_id"] and head["answer_characters"] == 0
    assert attribution["state"] == "unknown" and attribution["reason"] == "native_message_id_absent"
    record = attribution["first_unassigned_native_record_ref"]
    assert record["sha256"] == wire_digest(first_fragment["send"])
    assert record["connection_id"] == _read_turn(mcp, head)["connection_id"]
    assert record["sequence"] > 0 and head["turn_id"] != old["turn_id"]

    lab.peers.release(provider, "before-new-terminal", connection=2)
    terminal = settled(mcp, task)
    page = mcp.call("result", task_id=task, turn_id=head["turn_id"])
    answer = page["text"]
    assert terminal["business_outcome"] == "unknown" and not terminal["final"] and terminal["answer_attribution"] == attribution
    assert answer == "" and page["answer_attribution"] == attribution
    assert pages(mcp, "result", task_id=task, turn_id=old["turn_id"])[1] == "confirmed old answer"
    assert mcp.close() == 0
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert len(lab.peers.received(provider, connection=2, method="session/prompt")) == 1


def test_kimi_resume_replay_is_not_new_round_evidence_and_original_read_is_stable(lab):
    provider = "kimi"
    session = native_session(provider)
    first = _tagged_chunk(session, "first recorded answer", "first-message")
    reopen = startup_steps(provider, lab.workspace, session_id=session, resume=True)
    replay_frames = [step["send"] for step in reopen if step.get("send", {}).get("method") == "session/update"]
    assert any(frame["params"]["update"]["sessionUpdate"] == "agent_message_chunk" for frame in replay_frames)
    lab.peers.plan(provider, [*startup_steps(provider, lab.workspace, session_id=session),
                            prompt(session, "old"), first, native_result("old", stopReason="end_turn")])
    next_answer = _tagged_chunk(session, "second round after restart", "second-message")
    lab.peers.plan(provider, [*reopen, prompt(session, "new"), {"gate": "only-resume-replay"},
                            next_answer, native_result("new", stopReason="end_turn")], connection=2)
    owner = connect(lab)
    task = accepted(owner.dispatch(provider), provider)["task_id"]
    old = settled(owner, task)
    old_turn = _read_turn(owner, old)
    owner.close()

    restarted = connect(lab)
    new = accepted(restarted.call("followup", task_id=task, request_key="new", instruction="after restart"), provider)
    lab.peers.wait_gate(provider, "only-resume-replay", connection=2)
    assert all(frame in _sent_messages(lab, provider, connection=2) for frame in replay_frames)
    [load] = lab.peers.received(provider, method="session/load", connection=2)
    assert load["params"]["sessionId"] == session
    in_flight = eventually(lambda: restarted.call("status", task_id=task),
                           lambda head: head["write_status"] == "written")
    assert in_flight["operation_id"] == new["operation_id"] and in_flight["answer_characters"] == 0
    reads = _observations(restarted, in_flight, "in_flight")
    [historical] = restarted.call("wait", tasks=[ref(old)], seconds=0)["completed"]
    lab.peers.release(provider, "only-resume-replay", connection=2)
    done = settled(restarted, task)
    turn = _read_turn(restarted, done)
    assert turn["connection_id"] != old_turn["connection_id"] and turn["native_session_id"] == session
    assert turn["turn_id"] != old["turn_id"] and turn["operation_id"] != old["operation_id"]
    assert pages(restarted, "result", task_id=task, turn_id=done["turn_id"])[1] == "second round after restart"
    assert pages(restarted, "result", task_id=task, turn_id=old["turn_id"])[1] == "first recorded answer"
    for connection in (1, 2):
        assert len(lab.peers.received(provider, method="session/prompt", connection=connection)) == 1
    assert not lab.peers.events(provider, connection=3)

    _write_and_evidence(reads, "written", None)
    evidence = _start_evidence(lab, old, first["send"], connection=old_turn["connection_id"])
    _write_and_evidence([historical], "written", evidence)
    _start_evidence(lab, done, next_answer["send"], connection=turn["connection_id"])


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
@pytest.mark.parametrize("terminal_type", ["error", "cancelled", "unrecognized-stop"])
def test_acp_native_terminal_does_not_invent_opening_evidence(lab, provider, terminal_type):
    session = native_session(provider)
    error = {"code": -32603, "message": "original native error"}
    reason = None if terminal_type == "error" else terminal_type
    if reason is None:
        terminal = {"send": {"jsonrpc": "2.0", "error": error}, "reply_to": "original", "fault": "acp-rpc-error"}
    else:
        terminal = native_result("original", stopReason=reason) | {"fault": terminal_type}
    lab.peers.plan(provider, [*startup_steps(provider, lab.workspace, session_id=session),
                            prompt(session, "original"), terminal])
    mcp = connect(lab)
    initial = accepted(mcp.dispatch(provider), provider)
    task = initial["task_id"]
    head = eventually(lambda: mcp.call("status", task_id=task), lambda value: value["prompt_terminal"])
    assert head["operation_id"] == initial["operation_id"] and head["stop_reason"] == (reason or "native_rpc_error")
    assert head["terminal_kind"] == {"error": "failed", "cancelled": "cancelled", "unrecognized-stop": "stopped"}[terminal_type]
    assert not head["final"] and not head["answer_characters"]
    assert not head["cancel_requested"] and head["native_stop_confirmed"] is (reason == "cancelled")
    assert head["state"] == head["terminal_kind"]
    reads = _observations(mcp, head, "completed")
    turn = _read_turn(mcp, head)
    assert head["terminal_basis"]["sha256"] == wire_digest({**terminal["send"], "id": turn["prompt_rpc_id"]})
    assert head["terminal_basis"]["source_ref"]["connection_id"] == turn["connection_id"]
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    _write_and_evidence(reads, "written", None)


def test_kimi_opening_callback_and_reply_keep_original_projection_and_confirmation(lab):
    provider = "kimi"
    session = native_session(provider)
    tool = "color-choice"
    form = callback(0, "elicitation/create", session, toolCallId=tool, mode="form",
                    message="Choose a color",
                    requestedSchema={"type": "object", "properties": {"q0": {"type": "string",
                                                                            "enum": ["Blue", "Green"]}},
                                     "required": ["q0"]})
    choice = {"q0": "Blue"}
    answer = reply(0, action="accept", content=choice)
    confirmed = update(session, "tool_call_update", toolCallId=tool, status="completed")
    lab.peers.plan(provider, [*startup_steps(provider, lab.workspace, session_id=session),
                            prompt(session, "original"), form, answer, {"gate": "reply-written"},
                            confirmed, {"gate": "reply-confirmed"},
                            chunk(provider, session, "Blue"), native_result("original", stopReason="end_turn")])
    mcp = connect(lab, "--kimi-permission-mode", "default", approve_legacy=True)
    initial = accepted(mcp.dispatch(provider), provider)
    task = initial["task_id"]
    head, pending = waiting(mcp, task, "question")
    assert pending["params"] == form["send"]["params"] and pending["generation"] == 1
    reads = _observations(mcp, head, "needs_interaction")
    for observed in reads:
        assert observed["pending_requests"] == [pending] and "pending_requests_limitation" not in observed
    connection, source = _original_callback(lab, head, pending["request_id"], form["send"])
    assert pending["native_record_ref"] == source
    response = mcp.call("respond", task_id=task, request_id=pending["request_id"], content=choice)
    assert ref(response) == ref(head) and response["request_id"] == pending["request_id"]
    assert response["write_status"] == "written" and response["delivery"]["state"] == "sent"
    lab.peers.wait_gate(provider, "reply-written")
    written = details(mcp, task, "observation")
    [request] = written["interactions"]
    assert request["state"] == "resolved" and request["method"] == pending["method"]
    assert request["request_id"] == pending["request_id"] and request["generation"] == pending["generation"]
    assert mcp.call("status", task_id=task)["pending_requests"] == []
    publish = details(mcp, task, "actions")
    [reply_action] = [row for row in publish if row["kind"] == "reply"]
    assert reply_action["action_id"] == response["action_id"] and reply_action["phase"] == "sent"
    lab.peers.release(provider, "reply-written")

    lab.peers.wait_gate(provider, "reply-confirmed")
    later = eventually(lambda: details(mcp, task, "actions"),
                       lambda rows: any(row["kind"] == "reply" and row["phase"] == "confirmed" for row in rows))
    [action] = [row for row in later if row["kind"] == "reply"]
    assert action["action_id"] == response["action_id"]
    assert action["native_receipt"]["source_sha256"] == wire_digest(confirmed["send"])
    lab.peers.release(provider, "reply-confirmed")
    done = settled(mcp, task)
    assert ref(done) == ref(head) and done["pending_requests"] == []
    assert [frame for frame in lab.peers.received(provider) if "result" in frame] == [answer["recv"]]
    assert len(lab.peers.received(provider, method="session/prompt")) == 1

    evidence = _start_evidence(lab, head, form["send"], connection=connection)
    assert source.endswith(evidence["native_record_ref"]["sha256"])
    _write_and_evidence(reads + [done], "written", evidence)


@pytest.mark.parametrize(("policy", "option"), [("auto-approve", "once-exact"), ("reject", "never-exact")])
@pytest.mark.parametrize("prefix_bytes", [0, 19], ids=["retry-known-zero", "retain-unknown"])
def test_dsh_automatic_reply_original_option_and_no_manual_wait(lab, policy, option, prefix_bytes):
    session = native_session("dsh")
    native_id = "exact-policy-request"
    options = [
        {"optionId": "always", "kind": "allow_always", "name": "Always"},
        {"optionId": "never-exact", "kind": "reject_once", "name": "Deny"},
        {"optionId": "once-exact", "kind": "allow_once", "name": "Allow once"},
    ]
    callback_step = callback(native_id, "session/request_permission", session,
                             toolCall={"toolCallId": "inspect", "title": "Inspect data"}, options=options)
    decision = selected(native_id, option)
    plan = [*startup_steps("dsh", lab.workspace, session_id=session), prompt(session, "original"), callback_step]
    if prefix_bytes == 0:
        plan += [{"gate": "retry-trigger"}, {**callback_step, "fault": "auto-permission-retry"}, decision,
                 {"gate": "before-terminal"}, native_result("original", stopReason="end_turn")]
    else:
        plan += [{"gate": "during-partial-reply"}, {**callback_step, "fault": "auto-permission-after-partial"}]
    lab.peers.plan("dsh", plan)
    env, witness, release = _write_cut(lab, {"id": native_id}, prefix_bytes)
    mcp = connect(lab, "--dsh-permission-policy", policy, env=env, approve_legacy=True)
    initial = accepted(mcp.dispatch("dsh"), "dsh")
    task = initial["task_id"]
    try:
        eventually(witness.exists, bool)
        cut = json.loads(witness.read_bytes())
        assert cut["frame"] == decision["recv"] and cut["written"] == prefix_bytes
        active = mcp.call("status", task_id=task)
        reads = _observations(mcp, active, "in_flight")
        assert all(not item["pending_requests"] for item in reads)
        observation = details(mcp, task, "observation")
        [request] = observation["interactions"]
        assert request["state"] == "attempting"
        assert request["method"] == callback_step["send"]["method"] and request["generation"] == 1
        request_id = request["request_id"]
        connection, original = _original_callback(lab, active, request_id, callback_step["send"])
        config = details(mcp, task, "configuration")
        assert config["requested"]["resolved"]["permissions.mode"] == policy
        if prefix_bytes:
            lab.peers.wait_gate("dsh", "during-partial-reply")
            lab.peers.release("dsh", "during-partial-reply")
            lab.peers.wait_for("dsh", lambda row: row.get("fault") == "auto-permission-after-partial")
            queued = eventually(lambda: mcp.call("status", task_id=task),
                                lambda item: item["projection"]["pending_record_count"] >= 1)
            assert ref(queued) == ref(active)
            # Isolate the ambiguous reply evidence from a later, independently
            # verified original process exit.
            leave_original_process_unverified(lab, active)
    finally:
        release.touch()
    if prefix_bytes == 0:
        lab.peers.wait_gate("dsh", "retry-trigger")
        eventually(lambda: details(mcp, task, "actions"),
                   lambda actions: any(item["kind"] == "reply" and item["phase"] == "not_sent" for item in actions))
        lab.peers.release("dsh", "retry-trigger")
        lab.peers.wait_gate("dsh", "before-terminal")
        echoed = eventually(lambda: details(mcp, task, "observation"),
                            lambda item: item["interactions"][0]["state"] == "resolved")
        assert echoed["interactions"][0]["request_id"] == request_id
        written = mcp.call("status", task_id=task)
        reads.extend(_observations(mcp, written, "in_flight"))
        lab.peers.release("dsh", "before-terminal")
        head = settled(mcp, task)
        assert [frame for frame in lab.peers.received("dsh") if "result" in frame] == [decision["recv"]]
        bucket = "completed"
    else:
        head = eventually(lambda: mcp.call("status", task_id=task), lambda item: item.get("observation_end_basis"))
        assert not head["prompt_terminal"]
        raw = lab.peers.wait_for("dsh", lambda event: event["event"] == "recv_raw")
        assert raw["data"].encode().hex() == cut["prefix_hex"]
        assert not [frame for frame in lab.peers.received("dsh") if "result" in frame]
        assert _original_callback(lab, head, request_id, callback_step["send"]) == (connection, original)
        bucket = "unknown"
    assert ref(head) == ref(active)
    reads.extend(_observations(mcp, head, bucket))
    [action] = [row for row in details(mcp, task, "actions") if row["kind"] == "reply"]
    from chancery.state.modeb_store import action_attempts

    [(receipt,)] = db_read(lab, """
        SELECT a.receipt FROM action a JOIN interaction i ON i.id=a.interaction
        WHERE a.action_id=? AND i.request_id=? AND i.conn=?
    """, (action["action_id"], request_id, connection))
    attempts = action_attempts(receipt)
    if prefix_bytes == 0:
        assert action["phase"] == "sent" and action["attempt"] == 2
        assert attempts[0]["zero_effect"] and attempts[0]["bytes_written"] == 0
    else:
        assert action["phase"] == "unknown" and action["attempt"] == 1
    assert all(not item["pending_requests"] for item in reads)
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1
    assert not lab.peers.events("dsh", connection=2)

    evidence = _start_evidence(lab, active, callback_step["send"], connection=connection)
    assert original.endswith(evidence["native_record_ref"]["sha256"])
    _write_and_evidence(reads, "written", evidence)


@pytest.mark.parametrize("matching_options", [0, 2], ids=["no-exact-option", "ambiguous-options"])
def test_dsh_missing_unique_permission_option_cancels_only_the_callback(lab, matching_options):
    session = native_session("dsh")
    option = {"optionId": "always", "kind": "allow_always", "name": "Always"}
    matches = [{"optionId": f"once-{n}", "kind": "allow_once", "name": "Allow once"}
               for n in range(matching_options)]
    request = callback("ambiguous-auto", "session/request_permission", session,
                       toolCall={"toolCallId": "inspect", "title": "Inspect"}, options=[option, *matches])
    cancelled = reply("ambiguous-auto", outcome={"outcome": "cancelled"})
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session), prompt(session, "held"),
        {**request, "fault": "no-unique-one-shot-option"}, cancelled,
    ])
    mcp = connect(lab)
    initial = accepted(mcp.dispatch("dsh"), "dsh")
    head = eventually(lambda: mcp.call("status", task_id=initial["task_id"]),
                      lambda status: status.get("observation_end_basis"))
    assert head["observation_end_basis"]["reason"] == "native_permission_option_unavailable"
    assert head["prompt_terminal"] is False and head["stop_reason"] is None
    assert head["native_stop_confirmed"] is False
    _observations(mcp, head, "unknown")
    [action] = [row for row in details(mcp, head["task_id"], "actions") if row["kind"] == "reply"]
    assert action["phase"] == "sent" and action["attempt"] == 1
    assert head["configuration"]["requested"]["resolved"]["permissions.mode"] == "auto-approve"
    peer_done(lab, "dsh")
    assert [row for row in lab.peers.received("dsh") if "result" in row] == [cancelled["recv"]]
    assert not lab.peers.received("dsh", method="session/cancel")
    assert mcp.close() == 0


def test_kimi_top_level_pending_limit_tracks_unconsumed_native_records(lab):
    session = native_session("kimi")
    form = callback(0, "elicitation/create", session, toolCallId="waiting-form", mode="form",
                    message="Pick a color", requestedSchema={"type": "object"})
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=session), prompt(session, "original"),
        chunk("kimi", session, "before"), {"gate": "hold-next-journal-member"},
        {**form, "fault": "callback-while-projection-stalled"}, {"gate": "add-pending-update"},
        chunk("kimi", session, "after"), reply(0, action="decline"),
        native_result("original", stopReason="end_turn"),
    ])
    mcp = connect(lab, "--kimi-permission-mode", "default", approve_legacy=True)
    receipt = accepted(mcp.dispatch(), "kimi")
    task = receipt["task_id"]
    lab.peers.wait_gate("kimi", "hold-next-journal-member")
    visible = eventually(lambda: mcp.call("status", task_id=task), lambda row: row["answer_characters"] == 6)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as stall, stall:
        stall.execute("BEGIN IMMEDIATE")
        lab.peers.release("kimi", "hold-next-journal-member")
        first = eventually(lambda: mcp.call("status", task_id=task),
                           lambda row: (row["projection"]["pending_record_count"] or 0) >= 1)
        oldest = first["projection"]["oldest_pending_received_at"]
        assert isinstance(oldest, str) and datetime.fromisoformat(oldest).tzinfo is not None
        lab.peers.wait_gate("kimi", "add-pending-update")
        lab.peers.release("kimi", "add-pending-update")
        head = eventually(lambda: mcp.call("status", task_id=task),
                          lambda row: (row["projection"]["pending_record_count"] or 0) >= 2)
        assert ref(head) == ref(visible) and not head["prompt_terminal"]
        for row in _observations(mcp, head, "in_flight"):
            assert row["pending_requests_limitation"] == "native_projection_pending"
            assert not row.get("pending_requests")
            assert row["projection"]["oldest_pending_received_at"] == oldest
    head = eventually(lambda: mcp.call("status", task_id=task),
                      lambda row: row["projection"]["pending_record_count"] == 0 and row.get("pending_requests"))
    [pending] = [row for row in head["pending_requests"] if row["kind"] == "question"]
    assert "pending_requests_limitation" not in head and ref(head) == ref(visible)
    _, source = _original_callback(lab, head, pending["request_id"], form["send"])
    assert pending["native_record_ref"] == source
    assert head["projection"]["pending_record_count"] == 0
    assert head["projection"]["oldest_pending_received_at"] is None
    assert mcp.call("respond", task_id=task, request_id=pending["request_id"], action="decline")[
        "write_status"] == "written"
    assert settled(mcp, task)["turn_id"] == visible["turn_id"]
    assert mcp.close() == 0


def test_mixed_wait_retains_references_when_the_sqlite_read_crosses_its_deadline(lab, record_property):
    session = native_session("kimi")
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=session), prompt(session, "original"),
        chunk("kimi", session, "historical answer"), native_result("original", stopReason="end_turn"),
    ])
    plan_acp_resume(lab, "kimi", session, [
        prompt(session, "current"), chunk("kimi", session, "current answer"),
        native_result("current", stopReason="end_turn"),
    ])
    mcp = connect(lab)
    entered = lab.directory / "deadline-read-entered"
    seconds = 0.05
    env = _child_patch(lab, f"""
from contextlib import contextmanager
from pathlib import Path
from threading import current_thread
from time import sleep
from chancery.state.modeb_store import ModeBState as State

entered = Path({str(entered)!r})
read = State.read

@contextmanager
def gated_read(state):
    with read(state) as db:
        if not current_thread().name.startswith("mcp-wait-") or entered.exists():
            yield db
            return
        stalled = False

        def hold_first_statement():
            nonlocal stalled
            if not stalled:
                stalled = True
                entered.touch()
                sleep({2 * seconds!r})
            return 0

        db.set_progress_handler(hold_first_statement, 1)
        try:
            yield db
        finally:
            db.set_progress_handler(None, 0)

State.read = gated_read
""")
    observer = connect(lab, env=env)
    past = settled(mcp, accepted(mcp.dispatch(), "kimi")["task_id"])
    task = past["task_id"]
    next_round = accepted(mcp.call("followup", task_id=task, request_key="deadline", instruction="current"), "kimi")
    current = settled(mcp, task)
    assert current["operation_id"] == next_round["operation_id"]
    references = [ref(current), ref(past)]
    # The progress callback holds the observer's first real SQLite statement.
    batch = observer.call("wait", tasks=references, seconds=seconds)
    assert entered.is_file()
    rows = [(bucket, row) for bucket in ("in_flight", "completed", "unknown", "needs_interaction")
            for row in batch[bucket]]
    by_operation = {row["operation_id"]: (bucket, row) for bucket, row in rows}
    assert len(rows) == len(by_operation) == len(references)
    for original in references:
        bucket, row = by_operation[original["operation_id"]]
        assert ref(row) == original
        if bucket == "unknown":
            assert row["reason"] == "deadline_before_read"
        else:
            assert bucket == "completed" and row["prompt_terminal"] is True
    # The first statement is held for twice the deadline, so at least one reference must cross it.
    assert batch["unknown"]
    record_property("deadline_before_read_count", len(batch["unknown"]))
    observed = observer.call("wait", tasks=references, seconds=0)
    assert sorted((ref(row) for row in observed["completed"]), key=lambda row: row["operation_id"]) == sorted(
        references, key=lambda row: row["operation_id"],
    )
    assert not observed["unknown"] and not observed["in_flight"] and not observed["needs_interaction"]
    assert observer.close() == mcp.close() == 0


def test_blocked_mixed_wait_returns_the_original_ref_on_service_eof(lab):
    session = native_session("kimi")
    entered = lab.directory / "wait-entered"
    env = _child_patch(lab, f"""
from pathlib import Path
from chancery.tasks.modeb import ModeBTaskService as TaskService

await_change = TaskService._await_change

def mark_wait(service, version, remaining):
    Path({str(entered)!r}).touch()
    return await_change(service, version, remaining)

TaskService._await_change = mark_wait
""")
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=session), prompt(session, "active"),
        chunk("kimi", session, "readable"), {"gate": "service-eof-while-active", "fault": "stop-while-waiting"},
    ])
    mcp = connect(lab, env=env)
    receipt = accepted(mcp.dispatch(), "kimi")
    task = receipt["task_id"]
    head = eventually(lambda: mcp.call("status", task_id=task), lambda row: row["answer_characters"] == 8)
    rpc = mcp.begin_call("wait", tasks=[ref(head)], seconds=25)
    eventually(entered.exists, bool)
    assert mcp.close() == 0
    outcome = mcp.receive_call(rpc)
    assert outcome["observation_stopped"] is True and outcome["wait_timed_out"] is False
    assert not outcome["completed"] and not outcome["needs_interaction"]
    [original] = outcome["in_flight"] + outcome["unknown"]
    assert ref(original) == ref(head) and original["prompt_terminal"] is False
    assert not lab.peers.received("kimi", method="session/cancel")
