"""Exercise Codex notifications and delayed control evidence through the MCP entry point."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import sqlite3
from textwrap import dedent

import pytest

from chancery.common import fingerprint
from contract.mcp_cases import accepted, db_read, details, eventually, ref, refused
from peers.codex_frames import (
    THREAD_ID, TURN_ID, callback_step, history_steps, initialize_steps, resolved_step, terminal_turn, turn_steps,
)
from peers.control import BINARIES
from chancery.tasks.codex_projection import codex_reply_attempted, codex_request_key
from unit.codex_service_cases import (
    child_probe, delivered_answer, final_item, final_page, finish_turn, head_when, item_query, opening, serve_codex,
    terminal_frame,
)


@pytest.mark.parametrize("difference", [
    None, "method", "thread_id", "native_turn_id", "connection_id", "owner_epoch", "outbound", "different-body",
    "deferred", "wrong-entry",
])
def test_point_read_answer_requires_a_bound_inbound_final_item(difference):
    from chancery.tasks.codex_projection import _point_read_answer_source

    event = {
        "method": "thread/items/read", "thread_id": THREAD_ID, "native_turn_id": TURN_ID,
        "connection_id": "the-observation", "owner_epoch": 2, "operation_id": "local-op", "turn_id": "local-turn",
        "final": True, "text": "complete offline answer",
    }
    raw = {field: event[field] for field in ("method", "thread_id", "native_turn_id", "connection_id", "owner_epoch")}
    item = {"id": "persisted-final-item", "type": "agentMessage", "phase": "final_answer", "text": event["text"]}
    entry = {"turnId": TURN_ID, "item": item}
    raw.update(direction="in", frame={"id": 5, "result": {"data": [entry]}})
    original = {field: event[field] for field in ("operation_id", "turn_id", "connection_id", "owner_epoch")}
    if difference in raw:
        raw[difference] = "wrong"
    elif difference == "outbound":
        raw["direction"] = "out"
    elif difference == "different-body":
        item["text"] = "another answer"
    elif difference == "deferred":
        entry["outputDeferred"] = True
    elif difference == "wrong-entry":
        entry["turnId"] = "another-native-round"
    assert _point_read_answer_source(original, raw, event) is (difference is None)


def claude_call(mcp, tool, arguments, use_id):
    wire = mcp.request("tools/call", {
        "name": tool, "arguments": arguments, "_meta": {"claudecode/toolUseId": use_id},
    })["result"]
    assert wire["isError"] is False, wire
    return json.loads(wire["content"][0]["text"]), {
        "hook_event_name": "PostToolUse", "session_id": "offline-claude-session", "tool_use_id": use_id,
        "tool_name": f"mcp__agent_chancery__{tool}", "tool_response": wire["content"],
    }


@pytest.mark.parametrize("read_tool", ["status", "result"])
def test_claude_consumes_the_first_completed_notice_with_the_verified_codex_answer(lab, read_tool):
    text = "正文核验提交后送达完成提醒"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal_turn()),
        {"recv": item_query(), "capture_id": "held-answer"}, {"gate": "answer-before-wakeup"},
        {"send": final_page(text), "reply_to": "held-answer"},
    ])
    mcp = serve_codex(lab, "--claude-hook-wake", client_name="claude-code")
    receipt, dispatch_hook = claude_call(mcp, "dispatch", {
        "provider": "codex", "workspace": str(lab.workspace), "instruction": "offline wakeup", "request_key": "wakeup",
    }, "toolu_offline_dispatch")
    accepted(receipt, "codex")
    lab.peers.wait_gate("codex", "answer-before-wakeup")
    ticket = receipt["claude_wakeup"]["ticket"]
    with ThreadPoolExecutor(max_workers=1) as worker:
        running = worker.submit(lab.cli, "hook", "watch", "--state-dir", lab.root, input=dispatch_hook, timeout=5)
        try:
            eventually(lambda: db_read(lab, "SELECT host_session FROM codex_host_subscription WHERE ticket=?",
                                       (ticket,)), lambda rows: rows == [("offline-claude-session",)])
            assert not running.done()
            assert db_read(lab, "SELECT event_key FROM codex_host_event WHERE ticket=?", (ticket,)) == []
        finally:
            lab.peers.release("codex", "answer-before-wakeup")
        watch = running.result()
    assert watch.returncode == 2 and not watch.stdout, watch.stderr
    noticed = json.loads(watch.stderr)
    assert noticed["event"] == "completed" and noticed["prompt_terminal"] and noticed["final"] is True

    def stored_event():
        [row] = db_read(lab, "SELECT event_revision,observed_json,consumption_json FROM codex_host_event WHERE ticket=?",
                        (ticket,))
        return row

    revision, sent_snapshot, consumed = stored_event()
    assert json.loads(sent_snapshot)["final"] is True and consumed is None
    final = delivered_answer(mcp, receipt, text)
    assert all(noticed["ref"][key] == value for key, value in ref(final).items())
    arguments = {"task_id": receipt["task_id"]}
    if read_tool == "result":
        arguments |= {"section": "answer", "turn_id": final["turn_id"]}
    read, consume_hook = claude_call(mcp, read_tool, arguments, "toolu_offline_read")
    [proof] = read["claude_wakeup"]["proofs"]
    assert ref(read) == ref(final) and read["final"]
    assert proof["event_key"] == "completed" and proof["event_revision"] == revision

    completed = lab.cli("hook", "consume", "--state-dir", lab.root, input=consume_hook)
    assert completed.returncode == 0 and not completed.stderr, completed
    saved_revision, saved_snapshot, consumed = stored_event()
    assert (saved_revision, saved_snapshot) == (revision, sent_snapshot)
    assert consumed is not None
    assert json.loads(consumed)["proof"] == proof["proof"]
    assert mcp.close() == 0


@pytest.mark.parametrize("cut", ["before-record", "before-projection"])
def test_codex_durable_callback_closure_is_pending_until_its_projection_applies(lab, cut):
    entered = lab.directory / "native-closure-at-apply-gate"
    release = lab.directory / "apply-closure"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.codex_controller import CodexController

        cut = {cut!r}
        record, emit = CodexController.record, CodexController.emit

        def pause():
            Path({str(entered)!r}).touch()
            deadline = monotonic() + 8
            while not Path({str(release)!r}).exists():
                assert monotonic() < deadline
                sleep(0.005)

        def paused_record(self, evidence):
            if cut == "before-record" and evidence.get("method") == "serverRequest/resolved":
                pause()
            return record(self, evidence)

        def paused_emit(self, event):
            if (cut == "before-projection" and event.get("kind") == "callback_resolved"
                    and event.get("method") == "serverRequest/resolved"):
                pause()
            return emit(self, event)

        CodexController.record = paused_record
        CodexController.emit = paused_emit
    """)
    rpc_id = 7
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), callback_step("command-request", workspace=lab.workspace, rpc_id=rpc_id),
        {"gate": "send-closure"}, resolved_step(rpc_id), {"gate": "keep-original-active"}, *finish_turn(lab),
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    original = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = original["pending_requests"]
    assert original["state"] == "waiting_for_approval"
    try:
        lab.peers.release("codex", "send-closure")
        eventually(entered.exists, bool)
        visible = db_read(lab, """
            SELECT event_id,recorded_at,payload FROM codex_evidence WHERE task_id=? AND turn_id=? AND kind='native_record'
              AND json_extract(CAST(payload AS TEXT),'$.method')='serverRequest/resolved'
              AND json_extract(CAST(payload AS TEXT),'$.frame.params.requestId')=?
        """, (original["task_id"], original["turn_id"], rpc_id))
        head = mcp.call("status", task_id=original["task_id"])
        batch = mcp.call("wait", tasks=[ref(original)], seconds=0)
        if visible:
            event_id, recorded_at, raw = max(visible, key=lambda row: row[0])
            assert json.loads(raw)["frame"]["params"]["requestId"] == rpc_id
            projection = head["projection"]
            assert projection["received_seq"] >= projection["durable_seq"] >= event_id
            assert not head.get("pending_requests") and not batch["needs_interaction"]
            assert [ref(row) for row in batch["in_flight"]] == [ref(original)]
            if (projection["consumed_seq"] or 0) < event_id:
                assert projection["pending_record_count"] > 0
                assert projection["oldest_pending_received_at"] <= recorded_at
                assert head["pending_requests_limitation"] == "native_projection_pending"
            else:
                [request] = details(mcp, receipt["task_id"], "observation")["interactions"]
                assert request["request_id"] == pending["request_id"] and request["state"] == "ended"
        else:
            # Atomic raw/projection commits can keep both parts of the closure invisible at this gate.
            assert bool(head.get("pending_requests")) == bool(batch["needs_interaction"])
    finally:
        release.touch()

    done = head_when(mcp, receipt, lambda row: row.get("pending_requests") == []
                     and row["projection"]["pending_record_count"] == 0)
    assert done["projection"]["consumed_seq"] == done["projection"]["durable_seq"]
    [request] = details(mcp, receipt["task_id"], "observation")["interactions"]
    assert request["request_id"] == pending["request_id"] and request["state"] == "ended"
    lab.peers.release("codex", "keep-original-active")
    delivered_answer(mcp, receipt)
    assert mcp.close() == 0


def original_action(mcp, receipt, kind):
    [action] = [row for row in details(mcp, receipt["task_id"], "actions")["actions"]
                if row["operation_id"] == receipt["operation_id"] and row["kind"] == kind]
    return action


def delay_written_receipt(lab, method):
    blocked = lab.directory / "receipt-delayed"
    release = lab.directory / "persist-receipt"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.tasks.codex_controller import CodexController

        record = CodexController.record

        def gated(self, evidence):
            if (evidence.get("direction") == "local" and evidence.get("method") == {method!r}
                    and evidence["frame"].get("write_status") == "written"
                    and not Path({str(release)!r}).exists()):
                Path({str(blocked)!r}).touch()
                raise OSError("offline receipt persistence gate")
            return record(self, evidence)

        CodexController.record = gated
    """)
    return env, blocked, release


def test_codex_native_closure_before_first_response_byte_does_not_confirm_reply(lab):
    admitted = lab.directory / "reply-admitted"
    resume = lab.directory / "resume-reply"
    queued = lab.directory / "closure-queued"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.native.codex.connection import AppServer
        from chancery.tasks.codex import CodexDriver

        respond, receive = CodexDriver.respond, AppServer._receive

        def pause(self, *args, **kwargs):
            Path({str(admitted)!r}).touch()
            deadline = monotonic() + 8
            while not Path({str(resume)!r}).exists():
                assert monotonic() < deadline
                sleep(0.005)
            return respond(self, *args, **kwargs)

        def witness(self, raw, message, context=None):
            receive(self, raw, message, context)
            if (message or {{}}).get("method") == "serverRequest/resolved":
                Path({str(queued)!r}).touch()

        CodexDriver.respond = pause
        AppServer._receive = witness
    """)
    rpc_id = 9
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), callback_step("command-request", workspace=lab.workspace, rpc_id=rpc_id),
        {"gate": "close-before-first-reply-byte"}, resolved_step(rpc_id),
        {"gate": "observe-closed-original"}, *finish_turn(lab),
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    original = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = original["pending_requests"]
    option = next(row["option_id"] for row in pending["options"] if row["respondable"])
    response = mcp.begin_call("respond", task_id=original["task_id"], request_id=pending["request_id"],
                              option_id=option, review_sha256=pending["review_sha256"])
    try:
        eventually(admitted.exists, bool)
        attempt = original_action(mcp, receipt, "reply")
        assert attempt["phase"] == "attempting"
        lab.peers.release("codex", "close-before-first-reply-byte")
        eventually(queued.exists, bool)
    finally:
        resume.touch()
    refused(mcp.receive_call(response), "binding_mismatch")
    lab.peers.wait_gate("codex", "observe-closed-original")
    action = original_action(mcp, receipt, "reply")
    assert action["action_id"] == attempt["action_id"] and action["attempt_no"] == 1
    assert action["write_status"] == "not_written" and action["phase"] == "not_sent"
    assert action["native_receipt"] is None
    [closed] = details(mcp, receipt["task_id"], "observation")["interactions"]
    assert closed["request_id"] == pending["request_id"] and closed["state"] == "ended"
    assert [(rpc_id,)] == db_read(lab, """
        SELECT json_extract(CAST(payload AS TEXT),'$.frame.params.requestId') FROM codex_evidence
        WHERE turn_id=? AND kind='native_record' AND json_extract(CAST(payload AS TEXT),'$.method')='serverRequest/resolved'
    """, (original["turn_id"],))
    lab.peers.release("codex", "observe-closed-original")
    delivered_answer(mcp, receipt)
    assert mcp.close() == 0
    assert all("method" in message for message in lab.peers.received("codex"))


def test_codex_reply_is_confirmed_when_delayed_write_receipt_matches_closed_request(lab):
    rpc_id = 10
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=rpc_id)
    env, blocked, release = delay_written_receipt(lab, request["send"]["method"])
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), request, {"recv": {"id": rpc_id}}, resolved_step(rpc_id),
        {"gate": "keep-replied-round-open"}, *finish_turn(lab),
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = head["pending_requests"]
    option = next(row["option_id"] for row in pending["options"] if row["respondable"])
    try:
        reply = mcp.call("respond", task_id=head["task_id"], request_id=pending["request_id"], option_id=option)
        assert reply["delivery"]["write_status"] == "written"
        eventually(blocked.exists, bool)
        ended = head_when(mcp, receipt, lambda row: row.get("pending_requests") == [])
        assert not ended["prompt_terminal"]
        prior = original_action(mcp, receipt, "reply")
        assert "write_receipt_ref" not in prior["evidence"] and prior["native_receipt"] is None
    finally:
        release.touch()
    finished = eventually(lambda: original_action(mcp, receipt, "reply"),
                          lambda row: row["evidence"].get("write_receipt_ref"))
    assert finished["action_id"] == prior["action_id"] and finished["attempt_no"] == 1
    assert finished["phase"] == "confirmed" and finished["write_status"] == "written"
    assert finished["native_receipt"]["confirmed_effect"] == "native_request_closed"
    lab.peers.release("codex", "keep-replied-round-open")
    delivered_answer(mcp, receipt)
    assert mcp.close() == 0
    [written] = [message for message in lab.peers.received("codex") if "method" not in message]
    assert written["id"] == rpc_id


@pytest.mark.parametrize(("saved_receipt", "difference"), [
    pytest.param(True, None, id="same-written"),
    pytest.param(False, None, id="same-receipt-lost"),
    pytest.param(True, "itemId", id="another-item"),
    pytest.param(True, "approvalId", id="another-approval"),
    pytest.param(True, "id_type", id="different-id-type"),
    pytest.param(True, "command", id="changed-command-scope"),
])
def test_codex_resent_request_across_connections_retains_original_reply(lab, saved_receipt, difference):
    rpc_id = 17
    native_request = callback_step("command-request", workspace=lab.workspace, rpc_id=rpc_id)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), native_request, {"recv": {"id": rpc_id}}])
    env, blocked, _ = (None, None, None) if saved_receipt else delay_written_receipt(lab, native_request["send"]["method"])
    owner = serve_codex(lab, env=env)
    receipt = accepted(owner.dispatch("codex"), "codex")
    original = head_when(owner, receipt, lambda row: row.get("pending_requests"))
    [pending] = original["pending_requests"]
    [(original_id, original_bytes)] = db_read(lab, """
        SELECT event_id,payload FROM codex_evidence WHERE task_id=? AND connection_id=? AND kind='native_record'
          AND json_extract(payload,'$.direction')='in' AND json_extract(payload,'$.method')=?
    """, (original["task_id"], pending["request"]["connection_id"], native_request["send"]["method"]))
    original_arrival = json.loads(original_bytes)
    assert "capture_native_record_ref" not in original_arrival and type(original_arrival["receive_seq"]) is int
    assert original_arrival["frame"] == native_request["send"]
    assert pending["native_record_ref"] == {
        "source": "codex_app_server", "event_id": original_id, "byte_length": len(original_bytes),
        "sha256": hashlib.sha256(original_bytes).hexdigest(),
    }
    assert [row["message"] for row in lab.peers.events("codex") if row["event"] == "send"
            and row["message"].get("method") == native_request["send"]["method"]] == [native_request["send"]]
    option = next(row["option_id"] for row in pending["options"] if row["respondable"])
    reply = owner.call("respond", task_id=original["task_id"], request_id=pending["request_id"], option_id=option)
    assert reply["delivery"]["write_status"] == "written"
    previous_action = original_action(owner, receipt, "reply")
    if blocked is not None:
        eventually(blocked.exists, bool)
        assert "write_receipt_ref" not in previous_action["evidence"]
        previous_action |= {"phase": "attempting", "write_status": "unknown"}
    assert owner.kill() < 0
    lab.peers.wait_for("codex", lambda row: row["event"] == "eof")

    text = "original answer after resolution on the reader"
    native_turn = terminal_turn()
    replayed_request = callback_step("command-request", workspace=lab.workspace,
                                     rpc_id=str(rpc_id) if difference == "id_type" else rpc_id)
    if difference not in {None, "id_type"}:
        replayed_request["send"]["params"][difference] = "different offline callback scope"
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, other_process=True, items={TURN_ID: [[final_item(text)]]}),
        {"recv": {"method": "thread/turns/list"}, "capture_id": "history"}, replayed_request,
        {"send": {"result": {"data": [native_turn], "nextCursor": None, "backwardsCursor": None}},
         "reply_to": "history"},
    ], connection=2)
    reader = serve_codex(lab)
    assert ref(delivered_answer(reader, receipt, text)) == ref(original)
    [replay] = [row["message"] for row in lab.peers.events("codex", connection=2)
                if row["event"] == "send" and row["message"].get("method") == native_request["send"]["method"]]
    assert replay == replayed_request["send"]
    physical, verified = db_read(lab, """
        SELECT event_id,connection_id,owner_epoch,operation_id,turn_id,payload FROM codex_evidence
        WHERE task_id=? AND kind='native_record'
          AND json_extract(payload,'$.direction')='in'
          AND json_extract(payload,'$.method')=? AND connection_id<>?
        ORDER BY event_id
    """, (original["task_id"], replay["method"], previous_action["target"]["connection_id"]))
    receipt_id, receipt_conn, receipt_epoch, _, _, receipt_payload = physical
    event_id, connection, epoch, operation, turn, payload = verified
    receipt_body = json.loads(receipt_payload)
    assert receipt_id < event_id and (receipt_conn, receipt_epoch) == (connection, epoch)
    assert type(receipt_body.get("receive_seq")) is int and receipt_body["frame"]["params"]["payloadOmitted"] is True
    assert epoch > previous_action["target"]["owner_epoch"]
    [(projected_id, projected)] = db_read(lab, """
        SELECT event_id,payload FROM codex_evidence WHERE kind='callback' AND turn_id=? AND connection_id=?
    """, (original["turn_id"], connection))
    scope = json.loads(projected)
    assert event_id < projected_id
    arrival_ref = {"source": "codex_app_server", "event_id": event_id, "byte_length": len(payload),
                   "sha256": hashlib.sha256(payload).hexdigest()}
    captured = json.loads(payload)
    assert [raw for raw in (receipt_body, captured) if "capture_native_record_ref" not in raw] == [receipt_body]
    assert scope["native_record_ref"] == scope["scope_native_record_ref"] == arrival_ref
    assert captured["capture_native_record_ref"] == {
        "source": "codex_app_server", "event_id": receipt_id, "byte_length": len(receipt_payload),
        "sha256": hashlib.sha256(receipt_payload).hexdigest(),
    }
    assert "receive_seq" not in captured
    first_frame = receipt_body["frame"]
    assert (type(first_frame["id"]), first_frame["id"], first_frame["method"]) == (
        type(replay["id"]), replay["id"], replay["method"],
    )
    assert all(first_frame["params"][key] == replay["params"][key] for key in ("threadId", "turnId"))
    assert receipt_body["pending_frame_sha256"] == fingerprint(captured["frame"])
    assert (operation, turn) == (original["operation_id"], original["turn_id"])
    assert (captured["operation_id"], captured["turn_id"], captured["native_turn_id"]) == (operation, turn, TURN_ID)
    assert captured["direction"] == "in" and captured["frame"] == replay
    assert type(captured["frame"]["id"]) is type(replay["id"])
    assert scope["params"] == replay["params"]
    assert scope["request"]["native_turn_id"] == TURN_ID
    assert scope["respondable"] is False
    if difference is None or difference == "command":
        assert (scope["scope_sha256"] == pending["scope_sha256"]) is (difference is None)
    if difference == "command":
        assert codex_request_key(scope["request"]) == codex_request_key(pending["request"])
        database = lab.root / "store" / "state.sqlite3"
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            assert codex_reply_attempted(db, original["task_id"], scope["request"], pending["scope_sha256"])
            assert not codex_reply_attempted(db, original["task_id"], scope["request"], scope["scope_sha256"])
    observed = details(reader, original["task_id"], "observation")["interactions"]
    [saved] = [request for request in observed if request["request_id"] == pending["request_id"]]
    assert saved["native_request_id"] == rpc_id and saved["operation_id"] == previous_action["operation_id"]
    assert saved["turn_id"] == previous_action["turn_id"]
    if difference is None:
        assert observed == [saved]
    if difference in {"itemId", "approvalId", "id_type"}:
        [distinct] = [request for request in observed if request["request_id"] != pending["request_id"]]
        assert distinct["native_request_id"] == replay["id"] and distinct["state"] != "pending"
        assert distinct["turn_id"] == saved["turn_id"] and distinct["operation_id"] == saved["operation_id"]
    assert original_action(reader, receipt, "reply") == previous_action
    refused(reader.call("respond", task_id=original["task_id"], request_id=pending["request_id"],
                        option_id=option), "binding_mismatch")
    assert reader.close() == 0
    assert [message["id"] for message in lab.peers.received("codex") if "method" not in message] == [rpc_id]
    assert all(message.get("method") in {"initialize", "initialized", "thread/read", "thread/turns/list",
                                         "thread/items/list"} for message in lab.peers.received("codex", connection=2))


@pytest.mark.parametrize("stop", ["interrupted", "completed"])
def test_codex_cancel_merges_late_write_receipt_only_with_original_interruption(lab, stop):
    env, blocked, release = delay_written_receipt(lab, "turn/interrupt")
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(),
        {"recv": {"method": "turn/interrupt", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
         "capture_id": "interrupt"},
        {"send": {"result": {}}, "reply_to": "interrupt"}, terminal_frame(terminal_turn(status=stop)),
        {"recv": item_query()}, {"gate": "after-interrupt-terminal"},
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    active = head_when(mcp, receipt, lambda row: row["native_start_evidence"])
    try:
        cancel = mcp.call("cancel", task_id=active["task_id"])
        assert cancel["delivery"]["write_status"] == "written"
        eventually(blocked.exists, bool)
        terminal = head_when(mcp, receipt, lambda row: row["prompt_terminal"])
        assert ref(terminal) == ref(active) and terminal["stop_reason"] == stop
        assert terminal["native_stop_confirmed"] is False
        prior = original_action(mcp, receipt, "cancel")
        assert "write_receipt_ref" not in prior["evidence"] and prior["native_receipt"] is None
    finally:
        release.touch()

    action = eventually(lambda: original_action(mcp, receipt, "cancel"),
                        lambda row: row["evidence"].get("write_receipt_ref"))
    assert action["action_id"] == prior["action_id"] and action["attempt_no"] == 1
    assert action["turn_id"] == active["turn_id"] and action["write_status"] == "written"
    [original] = mcp.call("wait", tasks=[ref(active)], seconds=0)["completed"]
    if stop == "interrupted":
        assert action["phase"] == "confirmed" and original["native_stop_confirmed"] is True
        assert action["native_receipt"]["confirmed_effect"] == "native_prompt_cancelled"
        terminal_ref = action["native_receipt"]["native_record_ref"]["event_id"]
        [(native,)] = db_read(lab, "SELECT payload FROM codex_evidence WHERE event_id=?", (terminal_ref,))
        assert json.loads(native)["frame"]["params"]["turn"]["id"] == TURN_ID
    else:
        assert action["phase"] == "sent" and original["native_stop_confirmed"] is False
        assert action["native_receipt"] is None
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="turn/interrupt")) == 1


def test_codex_resources_and_bounded_stderr_reflect_live_and_released_transport(lab):
    marker = "offline-private-stderr-marker\n"
    count_file = lab.directory / "stderr-count"
    binary = lab.directory / "metered-stderr-peer"
    binary.write_text("#!/usr/bin/env -S python3 -S -B\n" + dedent(f"""
        from pathlib import Path
        import sys
        sys.path.insert(0, {str(BINARIES['codex'].parent)!r})
        from peer import Peer, main

        class MeteredStderr(Peer):
            def wait_gate(self, gate):
                super().wait_gate(gate)
                if gate == "measure-before-writing-stderr":
                    remaining = int(Path({str(count_file)!r}).read_text(encoding="ascii"))
                    block = {marker.encode('utf-8')!r} * 1024
                    while remaining:
                        remaining -= sys.stderr.buffer.write(block[:remaining])
                    sys.stderr.buffer.flush()

        raise SystemExit(main("codex", peer_factory=MeteredStderr))
    """), encoding="utf-8")
    binary.chmod(0o700)
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "measure-before-writing-stderr"},
        {"gate": "keep-transport-live"}, *finish_turn(lab),
    ])
    owner = serve_codex(lab, binary=binary)
    receipt = accepted(owner.dispatch("codex"), "codex")
    task_id = receipt["task_id"]
    peer = lab.peers.wait_for("codex", lambda row: row["event"] == "start")
    lab.peers.wait_gate("codex", "measure-before-writing-stderr")
    head_when(owner, receipt, lambda row: row["native_start_evidence"])
    live = details(owner, task_id, "resource")
    assert live["attached"] and live["pid"] == peer["pid"]
    assert live["process_started"] and live["transport_open"]
    assert live["process_exited"] is False and live["resources_released"] is False

    max_bytes = details(owner, task_id, "stderr")["max_bytes"]
    assert type(max_bytes) is int and max_bytes > 0
    size = max_bytes + 4 * len(marker.encode("utf-8"))
    count_file.write_text(str(size), encoding="ascii")
    lab.peers.release("codex", "measure-before-writing-stderr")
    lab.peers.wait_gate("codex", "keep-transport-live")
    stderr = eventually(lambda: details(owner, task_id, "stderr"), lambda row: row.get("bytes_received") == size)
    assert stderr["observation"] == "live" and not stderr["eof"]
    assert stderr["max_bytes"] == max_bytes
    assert stderr["bytes_dropped"] == stderr["tail_start_byte"] == size - max_bytes
    assert marker.rstrip() not in json.dumps(stderr)

    remote = serve_codex(lab)
    unobserved = details(remote, task_id, "resource")
    assert unobserved["attached"] is False and unobserved["process_started"] is True
    assert unobserved["pid"] == peer["pid"] and unobserved["transport_open"] is None
    assert unobserved["resources_released"] is None and unobserved["process_exited"] is None
    assert details(remote, task_id, "stderr")["observation"] == "unknown"
    assert remote.close() == 0

    lab.peers.release("codex", "keep-transport-live")
    delivered_answer(owner, receipt)
    assert owner.close() == 0

    reader = serve_codex(lab)
    stopped = details(reader, task_id, "resource")
    assert stopped["pid"] == peer["pid"] and stopped["process_exit_code"] == 0
    assert stopped["process_started"] and stopped["process_exited"] and stopped["resources_released"]
    assert stopped["attached"] is False and stopped["transport_open"] is False
    retained = details(reader, task_id, "stderr")
    assert retained["observation"] == "retained" and retained["bytes_received"] == size and retained["eof"]
    assert retained["bytes_dropped"] == stderr["bytes_dropped"] and marker.rstrip() not in json.dumps(retained)
    assert reader.close() == 0
