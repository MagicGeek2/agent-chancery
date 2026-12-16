"""Exercise Codex notifications and delayed control evidence through the MCP entry point."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from textwrap import dedent
from uuid import uuid4

import pytest

from chancery.common import fingerprint
from chancery.permissions.source import source_text
from chancery.tasks.codex import _inbound_evidence
from contract.mcp_cases import accepted, action_attempts, db_read, details, eventually, interaction_requests, ref, refused
from contract.test_v025_hosts import ClaudeHooks
from peers.codex_frames import (
    THREAD_ID, TURN_ID, callback_step, history_steps, initialize_steps, resolved_step, terminal_turn, turn_steps,
)
from peers.control import BINARIES
from unit.codex_service_cases import (
    child_probe, delivered_answer, final_item, final_page, finish_turn, head_when, item_query, opening, selected_turn, serve_codex,
    terminal_frame,
)


@pytest.mark.parametrize("difference", [
    None, "method", "thread_id", "native_turn_id", "connection_id", "owner_epoch", "outbound", "different-body",
    "deferred", "wrong-entry",
])
def test_point_read_answer_requires_a_bound_inbound_final_item(difference):
    from chancery.native.codex.history import read_persisted_item
    from chancery.native.codex.connection import CodexError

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
    try:
        persisted = read_persisted_item(raw["frame"]["result"], original, event["thread_id"],
                                        event["native_turn_id"], item["id"])
    except CodexError:
        persisted = None
    bound = (raw["direction"] == "in" and all(event[key] == raw[key] for key in
             ("method", "thread_id", "native_turn_id", "connection_id", "owner_epoch")))
    assert (bound and persisted is not None and not persisted.output_deferred
            and persisted.agrees_with_complete("final_answer", event["text"])) is (difference is None)


@pytest.mark.parametrize("read_tool", ["status", "result"])
def test_claude_consumes_the_first_completed_notice_with_the_verified_codex_answer(lab, read_tool):
    text = "正文核验提交后送达完成提醒"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal_turn()),
        {"recv": item_query(), "capture_id": "held-answer"}, {"gate": "answer-before-wakeup"},
        {"send": final_page(text), "reply_to": "held-answer"},
    ])
    session = str(uuid4())
    mcp = serve_codex(lab, "--claude-hook-wake", client_name="claude-code", env={"CLAUDE_CODE_SESSION_ID": session})
    hooks = ClaudeHooks(lab)
    receipt, dispatch_hook = hooks.call(mcp, "dispatch", {
        "provider": "codex", "workspace": str(lab.workspace), "instruction": "offline wakeup", "request_key": "wakeup",
    }, session, "toolu_offline_dispatch")
    accepted(receipt, "codex")
    lab.peers.wait_gate("codex", "answer-before-wakeup")
    ticket = receipt["claude_wakeup"]["ticket"]
    with ThreadPoolExecutor(max_workers=1) as worker:
        running = worker.submit(lab.cli, "hook", "watch", "--state-dir", lab.root, input=dispatch_hook, timeout=5)
        try:
            eventually(lambda: db_read(lab, "SELECT session FROM subscription WHERE ticket=?",
                                       (ticket,)), lambda rows: rows == [(session,)])
            assert not running.done()
            assert db_read(lab, """
                SELECT d.event_key FROM delivery d JOIN subscription s ON s.id=d.sub
                WHERE s.ticket=? AND d.state='host_received'
            """, (ticket,)) == []
        finally:
            lab.peers.release("codex", "answer-before-wakeup")
        watch = running.result()
    assert watch.returncode == 2 and not watch.stdout, watch.stderr
    noticed = json.loads(watch.stderr)
    assert noticed["event"] == "completed" and noticed["prompt_terminal"] and noticed["final"] is True

    def stored_event():
        [row] = db_read(lab, """
            SELECT d.revision,d.claim,d.consumption FROM delivery d JOIN subscription s ON s.id=d.sub
            WHERE s.ticket=? AND d.event_key=?
        """, (ticket, noticed["event"]))
        return row

    revision, sent_snapshot, consumed = stored_event()
    assert sent_snapshot is not None and consumed is None
    final = delivered_answer(mcp, receipt, text)
    assert all(noticed["ref"][key] == value for key, value in ref(final).items())
    arguments = {"task_id": receipt["task_id"]}
    if read_tool == "result":
        arguments |= {"section": "answer", "turn_id": final["turn_id"]}
    read, consume_hook = hooks.call(mcp, read_tool, arguments, session, "toolu_offline_read")
    [proof] = read["claude_wakeup"]["proofs"]
    assert ref(read) == ref(final) and read["final"]
    assert proof["event_key"] == "completed" and proof["event_revision"] == revision

    completed = lab.cli("hook", "consume", "--state-dir", lab.root, input=consume_hook)
    assert completed.returncode == 0 and not completed.stderr, completed
    saved_revision, saved_snapshot, consumed = stored_event()
    assert (saved_revision, saved_snapshot) == (revision, sent_snapshot)
    assert consumed is not None
    recorded = json.loads(consumed)
    [(tool, output)] = db_read(lab, "SELECT tool,output_json FROM call_audit WHERE invocation_id=?",
                               (recorded["invocation_id"],))
    facts = json.loads(output)
    assert tool == read_tool and facts["delivery_proofs"] == [proof["proof"]]
    assert recorded["frame_bytes"] == facts["frame_bytes"] == facts["bytes_written"]
    assert mcp.close() == 0


def stored_request(lab, original, pending, wire):
    [saved] = [row for row in interaction_requests(lab, original["task_id"])
               if row["request_id"] == pending["request_id"]]
    assert ref(saved) == ref(original)
    assert pending["request_id"] == fingerprint([saved["connection_id"], wire["method"], wire["id"]])[:32]
    assert json.loads(saved["native_turn_id"]) == TURN_ID
    assert json.loads(saved["rpc"]) == wire["id"] and type(json.loads(saved["rpc"])) is type(wire["id"])
    assert json.loads(saved["body"]) == wire and saved["sha256"] == hashlib.sha256(saved["body"]).hexdigest()
    return saved


def event_sha(method, native):
    return hashlib.sha256(source_text(_inbound_evidence(method, native)).encode()).hexdigest()


def command_reply(task, pending):
    option = next(row["option_id"] for row in pending["options"] if row["respondable"])
    return {"task_id": task, "request_id": pending["request_id"], "option_id": option,
            "review_sha256": pending["review_sha256"], "source_snapshot_sha256": pending["source_snapshot_sha256"]}


def original_action(mcp, original, kind):
    [action] = [row for row in details(mcp, original["task_id"], "actions", turn_id=original["turn_id"])
                if row["kind"] == kind]
    return action


@pytest.mark.parametrize("cut", ["before-record", "before-projection"])
def test_codex_callback_closure_is_committed_with_its_projection(lab, cut):
    entered = lab.directory / "native-closure-at-apply-gate"
    release = lab.directory / "apply-closure"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.modeb_controller import ModeBController

        cut = {cut!r}
        record, emit = ModeBController.codex_record, ModeBController.codex_event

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
            if cut == "before-projection" and event.get("kind") == "callback_resolved":
                pause()
            return emit(self, event)

        ModeBController.codex_record = paused_record
        ModeBController.codex_event = paused_emit
    """)
    rpc_id = 7
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=rpc_id)
    closure = resolved_step(rpc_id)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), request, {"gate": "send-closure"}, closure,
                            {"gate": "keep-original-active"}, *finish_turn(lab)])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    original = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = original["pending_requests"]
    assert original["state"] == "waiting_for_approval"
    try:
        lab.peers.release("codex", "send-closure")
        eventually(entered.exists, bool)
        prior = stored_request(lab, original, pending, request["send"])
        assert "native_resolution_sha256" not in json.loads(prior["binding"])
        assert prior["state"] == "pending"
        head = mcp.call("status", task_id=original["task_id"])
        batch = mcp.call("wait", tasks=[ref(original)], seconds=0)
        # The previous snapshot remains readable until the atomic resolution
        # commit. Neither read may offer an action past the receive frontier.
        assert not batch["needs_interaction"]
        [waiting] = batch["in_flight"]
        for view in (head, waiting):
            assert ref(view) == ref(original)
            assert view["pending_requests_limitation"] == "native_projection_pending"
            [held] = view["pending_requests"]
            assert held["request_id"] == pending["request_id"]
            assert not held["respondable"] and "respond_args" not in held
    finally:
        release.touch()
    done = head_when(mcp, receipt, lambda row: row.get("pending_requests") == [])
    assert ref(done) == ref(original) and not done["prompt_terminal"]
    closed = stored_request(lab, original, pending, request["send"])
    assert closed["state"] == "resolved"
    assert json.loads(closed["binding"])["native_resolution_sha256"] == event_sha("serverRequest/resolved", closure["send"])
    lab.peers.release("codex", "keep-original-active")
    delivered_answer(mcp, receipt)
    assert mcp.close() == 0


def delay_written_receipt(lab, method):
    blocked = lab.directory / "receipt-delayed"
    release = lab.directory / "persist-receipt"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.tasks.modeb_controller import ModeBController

        emit = ModeBController.codex_event

        def gated(self, event):
            if (event.get("kind") == "write_receipt" and event.get("method") == {method!r}
                    and event.get("write_status") == "written" and not Path({str(release)!r}).exists()):
                Path({str(blocked)!r}).touch()
                raise OSError("offline receipt persistence gate")
            return emit(self, event)

        ModeBController.codex_event = gated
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

        respond, enqueue = CodexDriver.respond, AppServer._enqueue

        def pause(self, *args, **kwargs):
            Path({str(admitted)!r}).touch()
            deadline = monotonic() + 8
            while not Path({str(resume)!r}).exists():
                assert monotonic() < deadline
                sleep(0.005)
            return respond(self, *args, **kwargs)

        def witness(self, packet, *, complete):
            enqueue(self, packet, complete=complete)
            if (packet.message or {{}}).get("method") == "serverRequest/resolved":
                Path({str(queued)!r}).touch()

        CodexDriver.respond = pause
        AppServer._enqueue = witness
    """)
    rpc_id = 9
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=rpc_id)
    closure = resolved_step(rpc_id)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), request, {"gate": "close-before-first-reply-byte"}, closure,
                            {"gate": "observe-closed-original"}, *finish_turn(lab)])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    original = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = original["pending_requests"]
    response = mcp.begin_call("respond", **command_reply(original["task_id"], pending))
    try:
        eventually(admitted.exists, bool)
        lab.peers.release("codex", "close-before-first-reply-byte")
        eventually(queued.exists, bool)
    finally:
        resume.touch()
    refused(mcp.receive_call(response), "binding_mismatch")
    lab.peers.wait_gate("codex", "observe-closed-original")
    actions = details(mcp, original["task_id"], "actions", turn_id=original["turn_id"])
    assert not any(action["kind"] == "reply" for action in actions)
    closed = stored_request(lab, original, pending, request["send"])
    assert closed["state"] == "resolved"
    assert json.loads(closed["binding"])["native_resolution_sha256"] == event_sha("serverRequest/resolved", closure["send"])
    lab.peers.release("codex", "observe-closed-original")
    delivered_answer(mcp, receipt)
    assert mcp.close() == 0
    assert all("method" in message for message in lab.peers.received("codex"))


def test_codex_reply_is_confirmed_when_delayed_write_receipt_matches_closed_request(lab):
    rpc_id = 10
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=rpc_id)
    closure = resolved_step(rpc_id)
    env, blocked, release = delay_written_receipt(lab, request["send"]["method"])
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), request, {"recv": {"id": rpc_id}}, closure,
                            {"gate": "keep-replied-round-open"}, *finish_turn(lab)])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = head["pending_requests"]
    try:
        reply = mcp.call("respond", **command_reply(head["task_id"], pending))
        assert reply["code"] == "delivery_unknown" and reply["this_call_may_have_sent"] and ref(reply) == ref(head)
        eventually(blocked.exists, bool)
        ended = head_when(mcp, receipt, lambda row: row.get("pending_requests") == [])
        assert not ended["prompt_terminal"]
        prior = original_action(mcp, head, "reply")
        assert prior["phase"] == "attempting"
        eventually(lambda: stored_request(lab, head, pending, request["send"]), lambda row: row["state"] == "resolved")
    finally:
        release.touch()
    finished = eventually(lambda: original_action(mcp, head, "reply"), lambda row: row["phase"] == "confirmed")
    assert finished["action_id"] == prior["action_id"] and finished["attempt"] == 1
    [attempt] = action_attempts(lab, finished["action_id"])
    assert attempt["basis"] == "native_request_resolved" and attempt["native_id"] == rpc_id
    assert attempt["source_sha256"] == event_sha("serverRequest/resolved", closure["send"])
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
    original_arrival = stored_request(lab, original, pending, native_request["send"])
    assert original_arrival["connection_id"] == selected_turn(owner, original)["connection_id"]
    approval = command_reply(original["task_id"], pending)
    reply = owner.call("respond", **approval)
    if blocked is None:
        assert reply["write_status"] == "written"
    else:
        assert reply["code"] == "delivery_unknown" and reply["this_call_may_have_sent"]
        eventually(blocked.exists, bool)
    previous_action = original_action(owner, original, "reply")
    assert previous_action["phase"] == ("sent" if saved_receipt else "attempting")
    assert reply["action_id"] == previous_action["action_id"]
    previous_attempts = action_attempts(lab, previous_action["action_id"])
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
    assert type(replay["id"]) is type(replayed_request["send"]["id"])
    stored = stored_request(lab, original, pending, native_request["send"])
    assert stored["sha256"] == original_arrival["sha256"] and stored["connection_id"] == original_arrival["connection_id"]
    assert stored["state"] == "unobservable"
    assert interaction_requests(lab, original["task_id"]) == [stored]
    later_action = original_action(reader, original, "reply")
    assert later_action["action_id"] == previous_action["action_id"] and later_action["attempt"] == 1
    later_attempts = action_attempts(lab, later_action["action_id"])
    if saved_receipt:
        assert later_action["phase"] == "sent" and later_attempts == previous_attempts
    else:
        assert later_action["phase"] in ("attempting", "unknown") and later_attempts[-1].get("bytes_written") is None
    rejection = reader.call("respond", **approval)
    refused(rejection, "binding_mismatch")
    assert ref(rejection) == ref(original)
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
        assert cancel["code"] == "delivery_unknown" and cancel["this_call_may_have_sent"] and ref(cancel) == ref(active)
        eventually(blocked.exists, bool)
        terminal = head_when(mcp, receipt, lambda row: row["prompt_terminal"])
        assert ref(terminal) == ref(active) and terminal["stop_reason"] == stop
        prior = original_action(mcp, active, "cancel")
        assert prior["phase"] == "attempting" and prior["action_id"] == cancel["action_id"]
    finally:
        release.touch()

    expected_phase = "confirmed" if stop == "interrupted" else "sent"
    action = eventually(lambda: original_action(mcp, active, "cancel"), lambda row: row["phase"] == expected_phase)
    assert action["action_id"] == prior["action_id"] and action["attempt"] == 1
    [attempt] = action_attempts(lab, action["action_id"])
    [interrupt] = lab.peers.received("codex", method="turn/interrupt")
    assert attempt["native_id"] == interrupt["id"] and attempt["bytes_written"] > 0
    if stop == "interrupted":
        assert attempt["basis"] == "native_prompt_cancelled" and attempt["native_confirmed"]
        native = terminal_frame(terminal_turn(status=stop))["send"]
        assert attempt["source_sha256"] == event_sha("turn/completed", native) == terminal["terminal_basis"]["sha256"]
    else:
        assert attempt["basis"] == "native_transport" and not attempt["native_confirmed"]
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
    assert unobserved["attached"] is False and unobserved["attachment"] == live["attachment"]
    assert "retirement" not in unobserved
    assert details(remote, task_id, "stderr")["observation"] == "unknown"
    assert remote.close() == 0

    lab.peers.release("codex", "keep-transport-live")
    delivered_answer(owner, receipt)
    assert owner.close() == 0

    reader = serve_codex(lab)
    stopped = details(reader, task_id, "resource")
    assert stopped["attachment"] == live["attachment"] and stopped["attached"] is False
    cleanup = stopped["retirement"]["cleanup"]
    assert cleanup["process_exit_code"] == 0 and cleanup["process_exited"]
    assert cleanup["resources_released"] and cleanup["transport_open"] is False
    retained = details(reader, task_id, "stderr")
    assert retained["observation"] == "retained" and retained["bytes_received"] == size and retained["eof"]
    assert retained["bytes_dropped"] == stderr["bytes_dropped"] and marker.rstrip() not in json.dumps(retained)
    assert reader.close() == 0
