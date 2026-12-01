"""Kimi and DeepSeek Harness evidence through MCP and scripted ACP peers."""

import base64
import gzip
import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path

import pytest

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


def _original_record(lab, origin, record_ref):
    assert record_ref["file_rel"].startswith(f"native/{origin['task_id']}/")
    journal = lab.root / "store" / record_ref["file_rel"]
    with journal.open("rb") as stream:
        stream.seek(record_ref["byte_offset"])
        compressed = stream.read(record_ref["byte_length"])
    assert len(compressed) == record_ref["byte_length"]
    assert hashlib.sha256(compressed).hexdigest() == record_ref["sha256"]
    lines = gzip.decompress(compressed).splitlines()
    assert len(lines) == record_ref["record_count"]
    ordinal = record_ref["member_ordinal"]
    assert 0 <= ordinal < len(lines)
    record = json.loads(lines[ordinal])
    assert record["seq"] == record_ref["seq"] == record_ref["first_seq"] + ordinal
    assert record["operation_id"] == origin["operation_id"]
    assert record["turn_id"] == origin["turn_id"]
    return record


def _raw_message(record, direction):
    assert record["direction"] == direction
    return json.loads(base64.b64decode(record["raw"], validate=True))


def _start_evidence(lab, head, frame, *, connection):
    evidence = head["native_start_evidence"]
    params = frame.get("params") or {}
    kinds = {frame.get("method") or "session/prompt"}
    if params.get("update"):
        kinds.add(params["update"]["sessionUpdate"])
    if frame.get("result", {}).get("stopReason"):
        kinds.add("native_stop")
    assert evidence["kind"] in kinds, evidence
    record = _original_record(lab, head, evidence["native_record_ref"])
    assert record["connection_id"] == connection
    assert _raw_message(record, "in") == frame
    return evidence


def _observations(mcp, head, bucket, *, dsh_progress=False):
    task = head["task_id"]
    single = mcp.call("wait", task_id=task, seconds=0)
    batch = mcp.call("wait", tasks=[ref(head)], seconds=0)
    [item] = batch[bucket]
    assert ref(single) == ref(item) == ref(head)
    assert single["wait_timed_out"] is (bucket == "in_flight" and not dsh_progress)
    assert batch["wait_timed_out"] is (bucket == "in_flight")
    for field in ("acceptance", "native_prompt_send_unknown", "state", "prompt_terminal", "terminal_kind",
                  "stop_reason", "final"):
        assert single[field] == item[field] == head[field], field
    if bucket == "unknown":
        assert single["observation_end_basis"] == item["observation_end_basis"] == head["observation_end_basis"]
        assert item["observation_ended"] is True and item["reason"] == "observation_ended_without_prompt_terminal"
    return [head, single, item]


def _write_and_evidence(observations, status, evidence):
    for item in observations:
        assert item["write_status"] == status, item
        assert item["native_start_evidence"] == evidence, item


def _sent_messages(lab, provider, *, connection=1):
    return [event["message"] for event in lab.peers.events(provider, connection=connection)
            if event["event"] == "send"]


def _read_turn(mcp, head):
    [row] = details(mcp, head["task_id"], "turns", turn_id=head["turn_id"])["turns"]
    assert ref(row) == ref(head)
    return row


def _prompt_action(mcp, head):
    [action] = [item for item in details(mcp, head["task_id"], "actions")["actions"]
                if item["operation_id"] == head["operation_id"] and item["kind"] == "prompt"]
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
    assert local["acceptance"] == "recorded_before_native_start"
    assert not local["attached"] and not local["prompt_terminal"]
    assert db_read(lab, "SELECT json_extract(output_json,'$.admitted') FROM call_audit "
                   "WHERE operation_id=? AND tool='dispatch'",
                   (local["operation_id"],)) == [(1,)]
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
                      lambda value: value["acceptance"] == "native_prompt_sent")
    assert live["attached"] and live["state"] == "running" and live["answer_characters"] == 0
    assert live["projection"]["observation"] == "live" and not live["prompt_terminal"]
    live_reads = _observations(mcp, live, "in_flight")
    assert _prompt_action(mcp, live)["write_status"] == "written"
    lab.peers.release(provider, "before-activity")

    lab.peers.wait_gate(provider, "before-tail")
    opened = eventually(lambda: mcp.call("status", task_id=task),
                        lambda value: value["answer_characters"] == len(first_text))
    assert not opened["prompt_terminal"] and ref(opened) == ref(live)
    opened_reads = _observations(mcp, opened, "in_flight", dsh_progress=provider == "dsh")
    lab.peers.release(provider, "before-tail")

    terminal = settled(mcp, task)
    assert ref(terminal) == ref(opened)
    assert terminal["state"] == ("completed" if provider == "kimi" else "prompt_ended")
    assert terminal["final"] is False and terminal["answer_characters"] == len(full_text)
    assert terminal["business_outcome"] == {"state": "unknown", "reason": "native_final_message_marker_unavailable"}
    assert terminal["answer_attribution"]["final_separated"] is False
    terminal_reads = _observations(mcp, terminal, "completed")
    turn = _read_turn(mcp, terminal)
    [request] = lab.peers.received(provider, method="session/prompt")
    assert turn["native_session_id"] == session and turn["prompt_rpc_id"] == request["id"]
    stop = _original_record(lab, terminal, turn["terminal_ref"])
    assert _raw_message(stop, "in") == {"jsonrpc": "2.0", "id": request["id"],
                                       "result": {"stopReason": "end_turn"}}
    assert stop["connection_id"] == turn["connection_id"]
    page, answer = pages(mcp, "result", task_id=task, turn_id=terminal["turn_id"], limit=2048)
    assert answer == full_text and ref(page) == ref(terminal)
    original = _prompt_action(mcp, terminal)
    assert original["phase"] == "confirmed" and original["write_status"] == "written"
    assert original["native_receipt"]["native_record_ref"] == turn["terminal_ref"]
    replay = mcp.dispatch(provider)
    assert replay["replayed"] and ref(replay) == ref(terminal)
    assert lab.peers.received(provider, method="session/prompt") == [request]
    assert not lab.peers.events(provider, connection=2)

    _write_and_evidence(local_reads, "not_started", None)
    _write_and_evidence(live_reads, "written", None)
    evidence = _start_evidence(lab, opened, first["send"], connection=turn["connection_id"])
    assert evidence["native_record_ref"]["seq"] < turn["terminal_ref"]["seq"]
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
                        lambda head: head["acceptance"] == "native_prompt_sent"
                        and head["answer_characters"] == (len(body) if activity else 0))
    assert active["state"] == "running" and not active["prompt_terminal"]
    timeout = owner.call("wait", tasks=[ref(active)], seconds=.01)
    assert timeout["wait_timed_out"] and ref(timeout["in_flight"][0]) == ref(active)
    # A connection break alone leaves this older turn without process evidence.
    leave_original_process_unverified(lab, active)

    lab.peers.release(provider, "before-disconnect")
    ended = eventually(lambda: owner.call("status", task_id=task), lambda head: head.get("observation_end_basis"))
    assert ref(ended) == ref(active) and not ended["attached"]
    assert ended["observation_end_basis"]["local_end"]["reason"] == "native_connection_lost"
    assert not ended["prompt_terminal"] and not ended["final"] and ended["stop_reason"] is None
    assert ended["terminal_kind"] is None
    ended_reads = _observations(owner, ended, "unknown")
    turn = _read_turn(owner, ended)
    assert turn["native_session_id"] == session and not turn["prompt_terminal"]

    owner.close()
    reader = connect(lab)
    after = reader.call("status", task_id=task)
    after_reads = _observations(reader, after, "unknown")
    replay = reader.dispatch(provider)
    assert replay["replayed"] and ref(replay) == ref(ended)
    assert replay["acceptance"] == "native_prompt_sent"
    page, answer = pages(reader, "result", task_id=task, turn_id=active["turn_id"])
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
        [attempt] = db_read(lab, "SELECT operation_id, phase FROM action WHERE kind='prompt'")
        assert attempt == (initial["operation_id"], "attempting")
        observer = connect(lab)
        sending = observer.call("status", task_id=task)
        assert sending["operation_id"] == initial["operation_id"]
        assert sending["acceptance"] == "native_prompt_send_pending" and not sending["prompt_terminal"]
        assert observer.close() == 0
    finally:
        release.touch()
    head = eventually(lambda: mcp.call("status", task_id=task), lambda item: item.get("observation_end_basis"))
    assert head["operation_id"] == initial["operation_id"] and head["turn_id"]
    assert not head["prompt_terminal"] and head["terminal_kind"] is None and head["stop_reason"] is None
    expected_status = "unknown" if prefix_bytes else "not_written"
    expected_acceptance = "native_prompt_send_unknown" if prefix_bytes else "prompt_not_sent"
    assert head["acceptance"] == expected_acceptance and head["native_prompt_send_unknown"] is bool(prefix_bytes)
    observed = _observations(mcp, head, "unknown")
    action = _prompt_action(mcp, head)
    assert action["write_status"] == expected_status
    local = _original_record(lab, head, action["evidence"]["write_ref"])
    assert local["origin"] == "write_receipt" and local["write_status"] == expected_status
    assert local["raw"] is None and local["action_id"] == action["action_id"]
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
    clock_gate = lab.directory / "expire-close-observation"
    env = _child_patch(lab, f"""
from pathlib import Path
import time
from chancery.tasks.controller import Controller

gate = Path({str(clock_gate)!r})
monotonic = time.monotonic
time.monotonic = lambda: monotonic() + (21 if gate.exists() else 0)
expire = Controller._expire_close_observation

def drain_late_reply(self):
    before = self.close_observation
    expire(self)
    if before is not None and self.close_observation is None:
        with self.condition:
            self.condition.wait_for(lambda: bool(self.pending), timeout=5)

Controller._expire_close_observation = drain_late_reply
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
    assert closing["state"] == "closing" and closing["session_close_requested"]
    assert not closing["native_session_closed"] and "close_observation_end_basis" not in closing
    clock_gate.touch()
    expired = eventually(lambda: mcp.call("status", task_id=task),
                         lambda head: head.get("close_observation_end_basis"))
    observation = expired["close_observation_end_basis"]
    assert observation["reason"] == "native_close_response_timeout" and observation["effect"] == "unknown"
    native_ref = _original_record(lab, first, observation["native_record_ref"])
    assert native_ref["direction"] == "local" and native_ref["origin"] == "close_response_timeout"
    assert native_ref["time_utc"] == observation["recorded_at"]
    assert native_ref["action_id"] == action["action_id"]
    waited = mcp.call("wait", task_id=task, seconds=0)
    assert ref(expired) == ref(waited) == ref(first)
    assert waited["close_observation_end_basis"] == observation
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
        assert task_view["recovery"]["state"] == "in_progress"
        assert not task_view["prompt_terminal"]
    task = replay["task_id"]
    head = eventually(lambda: reader.call("status", task_id=task), lambda item: item.get("observation_end_basis"))
    assert ref(replay) == ref(head) and head["acceptance"] == "native_prompt_send_unknown"
    assert not head["prompt_terminal"] and not head["final"] and head["terminal_kind"] is None
    observed = _observations(reader, head, "unknown")
    assert _prompt_action(reader, head)["write_status"] == "unknown"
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
    assert initial["acceptance"] == "followup_recorded_before_native_send"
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
    assert turn["native_binding"]["previous_turn_id"] == first_head["turn_id"]
    assert pages(mcp, "result", task_id=task, turn_id=final["turn_id"])[1] == unlabelled
    assert pages(mcp, "result", task_id=task, turn_id=first_head["turn_id"])[1] == "original answer"
    [historical] = mcp.call("wait", tasks=[ref(first_head)], seconds=0)["completed"]
    assert ref(historical) == ref(first_head)
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert len(lab.peers.received(provider, connection=2, method="session/prompt")) == 1

    _write_and_evidence(active_reads, "written", None)
    old_evidence = _start_evidence(lab, first_head, first["send"], connection=first_turn["connection_id"])
    _write_and_evidence([historical], "written", old_evidence)
    same_round_stop = {"jsonrpc": "2.0", "id": turn["prompt_rpc_id"], "result": {"stopReason": "end_turn"}}
    new_evidence = _start_evidence(lab, final, same_round_stop, connection=turn["connection_id"])
    assert new_evidence["native_record_ref"] == turn["terminal_ref"]


def test_kimi_unassigned_text_keeps_the_first_original_reference(lab):
    provider = "kimi"
    session = native_session(provider)
    fragments = ("unassigned first frame", "unassigned second frame")
    env = _child_patch(lab, f"""
from dataclasses import replace
import json
from chancery.tasks.controller import Controller

bind = Controller._frame_binding

def bind_without_previous_terminal(self, frame, message):
    text = (message or {{}}).get("params", {{}}).get("update", {{}}).get("content", {{}}).get("text")
    if text in {fragments!r}:
        # Fault-inject an overlapping receive window without a proved terminal.
        # The public task still uses the ordinary cold attachment.
        with self.state.read() as db:
            operation, turn, rpc = db.execute(
                "SELECT operation_id,turn_id,prompt_rpc_json FROM turn WHERE task_id=? AND session_prompt_seq=1",
                (self.task_id,),
            ).fetchone()
        frame = replace(frame, previous_prompt=(operation, turn, json.loads(rpc)), previous_terminal=None)
    return bind(self, frame, message)

Controller._frame_binding = bind_without_previous_terminal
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
                      lambda item: item.get("answer_attribution"))
    attribution = head["answer_attribution"]
    assert head["operation_id"] == followup["operation_id"] and head["answer_characters"] == 0
    assert attribution["state"] == "unknown" and attribution["reason"] == "native_message_id_absent"
    record = _original_record(lab, {"task_id": task, "operation_id": None, "turn_id": None},
                              attribution["first_unassigned_native_record_ref"])
    assert _raw_message(record, "in") == first_fragment["send"]
    assert record["receive_window"]["turn_id"] == head["turn_id"]
    assert record["receive_window"]["previous_turn_id"] == old["turn_id"]

    lab.peers.release(provider, "before-new-terminal", connection=2)
    terminal = settled(mcp, task)
    page, answer = pages(mcp, "result", task_id=task, turn_id=head["turn_id"])
    assert terminal["state"] == "needs_review" and terminal["answer_attribution"] == attribution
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
                           lambda head: head["acceptance"] == "native_prompt_sent")
    assert in_flight["operation_id"] == new["operation_id"] and in_flight["answer_characters"] == 0
    reads = _observations(restarted, in_flight, "in_flight")
    [historical] = restarted.call("wait", tasks=[ref(old)], seconds=0)["completed"]
    lab.peers.release(provider, "only-resume-replay", connection=2)
    done = settled(restarted, task)
    turn = _read_turn(restarted, done)
    assert turn["connection_id"] != old_turn["connection_id"] and turn["native_session_id"] == session
    assert turn["native_binding"]["previous_turn_id"] == old["turn_id"]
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
    assert head["operation_id"] == initial["operation_id"] and head["stop_reason"] == reason
    assert head["terminal_kind"] == ("native_rpc_error" if reason is None else "native_stop")
    assert head["final"] is False and head["answer_characters"] == 0
    assert not head["cancel_requested"] and not head["native_stop_confirmed"]
    native_states = {"error": "failed", "cancelled": "cancelled",
                     "unrecognized-stop": "needs_review" if provider == "kimi" else "prompt_ended"}
    assert head["state"] == native_states[terminal_type]
    reads = _observations(mcp, head, "completed")
    turn = _read_turn(mcp, head)
    record = _original_record(lab, head, turn["terminal_ref"])
    assert _raw_message(record, "in") == {**terminal["send"], "id": turn["prompt_rpc_id"]}
    assert record["connection_id"] == turn["connection_id"]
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
    record = _original_record(lab, head, pending["native_record_ref"])
    assert _raw_message(record, "in") == form["send"]
    response = mcp.call("respond", task_id=task, request_id=pending["request_id"], content=choice)
    assert ref(response) == ref(head) and response["request_id"] == pending["request_id"]
    assert response["delivery"]["write_status"] == "written" and response["delivery"]["native_receipt"] is None
    lab.peers.wait_gate(provider, "reply-written")
    written = details(mcp, task, "observation")
    [request] = written["interactions"]
    assert request["state"] == "reply_written" and request["method"] == pending["method"]
    assert request["native_request_id"] == 0 and type(request["native_request_id"]) is int
    assert request["request_id"] == pending["request_id"] and request["generation"] == pending["generation"]
    assert mcp.call("status", task_id=task)["pending_requests"] == []
    publish = details(mcp, task, "actions")
    [reply_action] = [row for row in publish["actions"] if row["kind"] == "reply"]
    assert reply_action["action_id"] == response["action_id"] and reply_action["phase"] == "sent"
    lab.peers.release(provider, "reply-written")

    lab.peers.wait_gate(provider, "reply-confirmed")
    later = eventually(lambda: details(mcp, task, "observation"),
                       lambda item: item["interactions"][0]["state"] == "confirmed")
    assert later["interactions"][0]["request_id"] == pending["request_id"]
    actions = details(mcp, task, "actions")["actions"]
    [action] = [row for row in actions if row["kind"] == "reply"]
    assert action["action_id"] == response["action_id"] and action["phase"] == "confirmed"
    source = _original_record(lab, head, action["native_receipt"]["native_record_ref"])
    assert _raw_message(source, "in") == confirmed["send"]
    lab.peers.release(provider, "reply-confirmed")
    done = settled(mcp, task)
    assert ref(done) == ref(head) and done["pending_requests"] == []
    assert [frame for frame in lab.peers.received(provider) if "result" in frame] == [answer["recv"]]
    assert len(lab.peers.received(provider, method="session/prompt")) == 1

    evidence = _start_evidence(lab, head, form["send"], connection=record["connection_id"])
    assert evidence["native_record_ref"] == pending["native_record_ref"]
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
        assert all("pending_requests" not in item for item in reads)
        observation = details(mcp, task, "observation")
        [request] = observation["interactions"]
        assert request["native_request_id"] == native_id and request["state"] == "auto_pending"
        assert request["method"] == callback_step["send"]["method"] and request["generation"] == 1
        request_id = request["request_id"]
        [(original,)] = db_read(lab, "SELECT json_extract(review_json,'$.native_record_ref') "
                               "FROM interaction WHERE request_id=?", (request_id,))
        original = json.loads(original)
        record = _original_record(lab, active, original)
        assert _raw_message(record, "in") == callback_step["send"]
        config = details(mcp, task, "configuration")
        assert config["permission_policy"] == policy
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
        eventually(lambda: details(mcp, task, "actions")["actions"],
                   lambda actions: any(item["kind"] == "reply" and item["phase"] == "not_sent" for item in actions))
        lab.peers.release("dsh", "retry-trigger")
        lab.peers.wait_gate("dsh", "before-terminal")
        echoed = eventually(lambda: details(mcp, task, "observation"),
                            lambda item: item["interactions"][0]["state"] == "reply_written")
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
        assert db_read(lab, """
            SELECT disposition FROM native_event WHERE task_id=? AND turn_id=? AND direction='in'
            AND rpc_id_json=? ORDER BY seq
        """, (task, active["turn_id"], json.dumps(native_id))) == [
            ("interaction_request",), ("duplicate_interaction_request",),
        ]
        bucket = "unknown"
    assert ref(head) == ref(active)
    reads.extend(_observations(mcp, head, bucket))
    [action] = [row for row in details(mcp, task, "actions")["actions"] if row["kind"] == "reply"]
    assert action["request_id"] == request_id and action["target"]["rpc_id"] == native_id
    assert action["target"]["connection_id"] == record["connection_id"]
    if prefix_bytes == 0:
        assert action["phase"] == "sent" and action["write_status"] == "written" and action["attempt_no"] == 2
        [prior] = action["evidence"]["attempts"]
        assert prior["attempt_no"] == 1 and prior["write_status"] == "not_written"
        first_receipt = _original_record(lab, head, prior["write_ref"])
        assert first_receipt["write_status"] == "not_written" and first_receipt["action_id"] == action["action_id"]
    else:
        assert action["phase"] == action["write_status"] == "unknown" and action["attempt_no"] == 1
    assert all("pending_requests" not in item for item in reads)
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1
    assert not lab.peers.events("dsh", connection=2)

    evidence = _start_evidence(lab, active, callback_step["send"], connection=record["connection_id"])
    assert evidence["native_record_ref"] == original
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
    assert head["observation_end_basis"]["local_end"]["reason"] == "native_permission_policy"
    assert head["prompt_terminal"] is False and head["stop_reason"] is None
    assert head["native_stop_confirmed"] is False
    _observations(mcp, head, "unknown")
    [action] = [row for row in details(mcp, head["task_id"], "actions")["actions"] if row["kind"] == "reply"]
    assert action["write_status"] == "written" and action["attempt_no"] == 1
    assert action["target"]["automatic_policy_error"]["policy"] == "auto-approve"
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
    original = _original_record(lab, head, pending["native_record_ref"])
    assert _raw_message(original, "in") == form["send"]
    assert oldest == original["time_utc"]
    assert head["projection"]["pending_record_count"] == 0
    assert head["projection"]["oldest_pending_received_at"] is None
    assert mcp.call("respond", task_id=task, request_id=pending["request_id"], action="decline")[
        "delivery"]["write_status"] == "written"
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
from chancery.state import State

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
from chancery.tasks import TaskService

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
