import json
import select

import pytest

from mcp_cases import (
    accepted, chunk, db_read, details, eventually, field_values, native_recv, native_result,
    native_session, pages, peer_done, prompt, ref, refused, settled,
)
from peers.control import startup_steps


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_two_processes_allow_reads_but_one_owner_writes_and_recovers(lab, provider):
    session = native_session(provider)
    lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session) + [
        prompt(session, "old"), chunk(provider, session, "original answer"), {"gate": "old-live"},
        native_result("old", stopReason="end_turn"),
    ])
    lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session, resume=True) + [
        prompt(session, "new", "continue after owner exit"),
        chunk(provider, session, "resumed answer", message="after-resume"),
        native_result("new", stopReason="end_turn"),
    ], connection=2)
    owner = lab.serve()
    receipt = accepted(owner.dispatch(provider), provider)
    task = receipt["task_id"]
    lab.peers.wait_gate(provider, "old-live")
    original = owner.call("status", task_id=task)

    rival = lab.serve()
    retained = rival.call("status", task_id=task)
    assert retained["operation_id"] == original["operation_id"] and not retained["attached"]
    assert not retained["prompt_terminal"], retained
    assert retained["state"] == "unknown" and retained["last_recorded_state"] == original["state"]
    assert retained["limitation"] == "original_native_connection_unobservable"
    refused(rival.call("cancel", task_id=task), "owner_conflict")
    if provider == "dsh":
        refused(rival.call("close", task_id=task), "owner_conflict")
    assert not lab.peers.received(provider, method="session/cancel")
    assert not lab.peers.received(provider, method="session/close")
    assert not lab.peers.events(provider, connection=2)

    lab.peers.release(provider, "old-live")
    first_end = settled(owner, task)
    _, first_answer = pages(rival, "result", task_id=task, turn_id=first_end["turn_id"], limit=6)
    assert first_answer == "original answer"
    owner.kill()
    still_readable = rival.call("status", task_id=task)
    assert ref(still_readable) == ref(first_end)
    assert still_readable["prompt_terminal"] and still_readable["stop_reason"] == "end_turn"
    assert not still_readable["attached"]
    assert "last_recorded_state" not in still_readable and "limitation" not in still_readable

    followup = accepted(rival.call("followup", task_id=task, request_key="recover",
                                  instruction="continue after owner exit"), provider)
    newest = settled(rival, task)
    assert newest["operation_id"] == followup["operation_id"]
    assert newest["turn_id"] != first_end["turn_id"]
    route = {"kimi": "session/load", "dsh": "session/resume"}[provider]
    [reattach] = lab.peers.received(provider, connection=2, method=route)
    assert reattach["params"]["sessionId"] == session
    assert not lab.peers.received(provider, connection=2, method="session/new")
    [new_native] = lab.peers.received(provider, connection=2, method="session/prompt")
    assert new_native["params"]["sessionId"] == session
    _, new_answer = pages(rival, "result", task_id=task)
    _, old_answer = pages(rival, "result", task_id=task, turn_id=first_end["turn_id"])
    assert (new_answer, old_answer) == ("resumed answer", "original answer")
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    peer_done(lab, provider, connection=2)


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
@pytest.mark.parametrize("stop", ["cancelled", "end_turn"], ids=["native-stop", "natural-completion"])
def test_cancel_and_terminal_are_distinct_and_never_replayed(lab, provider, stop):
    session = native_session(provider)
    lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session) + [
        prompt(session, "first"), chunk(provider, session, "before stop"),
        native_recv("session/cancel", {"sessionId": session}), {"gate": "before-terminal"},
        native_result("first", stopReason=stop),
        prompt(session, "second", "next turn"), {"gate": "before-duplicate"},
        native_result("first", stopReason="cancelled"),
        chunk(provider, session, "new turn", message="later"), {"gate": "before-new-terminal"},
        native_result("second", stopReason="end_turn"),
    ])
    mcp = lab.serve()
    task = accepted(mcp.dispatch(provider), provider)["task_id"]
    lab.peers.wait_for(provider, lambda event: event["event"] == "recv" and
                       event["message"].get("method") == "session/prompt")
    first = mcp.call("cancel", task_id=task)
    lab.peers.wait_gate(provider, "before-terminal")
    assert first["cancel_requested"] is True and first["native_stop_confirmed"] is False
    repeated = mcp.call("cancel", task_id=task)
    assert repeated["action_id"] == first["action_id"] and repeated["replayed"]
    interrupted = mcp.call("status", task_id=task)
    assert not interrupted["prompt_terminal"] and not interrupted["native_stop_confirmed"]

    lab.peers.release(provider, "before-terminal")
    alive = settled(mcp, task, stop=stop)
    assert alive["native_stop_confirmed"] is (stop == "cancelled")
    assert ref(alive) == ref(first)
    followup = accepted(mcp.call("followup", task_id=task, request_key="next", instruction="next turn"), provider)
    lab.peers.wait_gate(provider, "before-duplicate")
    lab.peers.release(provider, "before-duplicate")
    lab.peers.wait_gate(provider, "before-new-terminal")
    active = eventually(lambda: mcp.call("status", task_id=task),
                        lambda head: head.get("answer_characters") == len("new turn"))
    assert active["operation_id"] == followup["operation_id"]
    assert not active["prompt_terminal"] and not active["cancel_requested"]
    lab.peers.release(provider, "before-new-terminal")
    assert settled(mcp, task)["operation_id"] == followup["operation_id"]
    assert len(lab.peers.received(provider, method="session/cancel")) == 1
    assert not lab.peers.received(provider, method="session/close")


def test_dsh_cancel_before_session_exists_can_follow_up(lab):
    original = startup_steps("dsh", lab.workspace, session_id=native_session("dsh", "skipped"))
    lab.peers.plan("dsh", [
        original[0], {"gate": "startup"},
        {"send": {"jsonrpc": "2.0", "error": {"code": -32603, "message": "initialize refused"}},
         "reply_to": original[0]["capture_id"]},
    ])
    newer = native_session("dsh", "replacement")
    lab.peers.plan("dsh", startup_steps("dsh", lab.workspace, session_id=newer) + [
        prompt(newer, "first-real"), chunk("dsh", newer, "newly created"),
        native_result("first-real", stopReason="end_turn"),
    ], connection=2)
    mcp = lab.serve()
    draft = accepted(mcp.dispatch("dsh"), "dsh")
    task = draft["task_id"]
    lab.peers.wait_gate("dsh", "startup")
    close_before = mcp.call("cancel", task_id=task)
    assert close_before["operation_id"] == draft["operation_id"]
    lab.peers.release("dsh", "startup")
    old = eventually(lambda: mcp.call("status", task_id=task),
                     lambda head: head["acceptance"] == "prompt_not_sent")
    assert old["turn_id"] is None and not old["prompt_terminal"]
    assert not lab.peers.received("dsh", method="session/prompt")
    original_wait = mcp.call("wait", tasks=[{"task_id": task, "operation_id": draft["operation_id"]}], seconds=0)
    [observed] = original_wait["unknown"]
    assert observed["operation_id"] == draft["operation_id"] and observed["turn_id"] is None
    assert observed["observation_ended"] and observed["observation_end_basis"]
    restarted = accepted(mcp.call("followup", task_id=task, instruction="recover safe init",
                                  request_key="new"), "dsh")
    assert restarted["task_id"] == task and restarted["operation_id"] != draft["operation_id"]
    assert settled(mcp, task)["operation_id"] == restarted["operation_id"]


def test_dsh_close_during_new_session_suppresses_prompt(lab):
    session = native_session("dsh")
    steps = startup_steps("dsh", lab.workspace, session_id=session)
    new = next(index for index, step in enumerate(steps) if step.get("recv", {}).get("method") == "session/new")
    steps.insert(new + 1, {"gate": "before-new-reply"})
    steps += [native_recv("session/close", {"sessionId": session}, capture_id="close"), native_result("close")]
    lab.peers.plan("dsh", steps)
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch("dsh"), "dsh")
    lab.peers.wait_gate("dsh", "before-new-reply")
    close = mcp.call("close", task_id=receipt["task_id"])
    assert close["operation_id"] == receipt["operation_id"]
    assert close["session_close_requested"] and not close["native_session_closed"]
    lab.peers.release("dsh", "before-new-reply")
    peer_done(lab, "dsh")
    task = receipt["task_id"]
    head = eventually(lambda: mcp.call("status", task_id=task), lambda body: body["native_session_closed"])
    assert head["state"] == "closed"
    assert head["acceptance"] == "prompt_not_sent" and head["turn_id"] is None
    assert not head["prompt_terminal"] and not head["native_stop_confirmed"]
    assert not lab.peers.received("dsh", method="session/prompt")
    assert not lab.peers.received("dsh", method="session/cancel")


@pytest.mark.parametrize("proof", [False, True], ids=["bare-error", "no-effect-proven"])
def test_dsh_close_requires_direct_no_effect_evidence_to_retry(lab, proof):
    session = native_session("dsh")
    close_method = "session/close"
    error = {"code": -32603, "message": "close refused"}
    if proof:
        error["data"] = {"session_still_usable": True}
    steps = startup_steps("dsh", lab.workspace, session_id=session) + [
        prompt(session, "original"), chunk("dsh", session, "preserved partial answer"),
        native_recv(close_method, {"sessionId": session}, capture_id="refused-close"),
        {"send": {"jsonrpc": "2.0", "error": error}, "reply_to": "refused-close"},
        {"gate": "body-ended"}, native_result("original", stopReason="end_turn"),
    ]
    if proof:
        steps += [native_recv(close_method, {"sessionId": session}, capture_id="new-close"),
                  native_result("new-close")]
    lab.peers.plan("dsh", steps)
    mcp = lab.serve()
    task = accepted(mcp.dispatch("dsh"), "dsh")["task_id"]
    lab.peers.wait_for("dsh", lambda event: event["event"] == "recv" and
                       event["message"].get("method") == "session/prompt")
    first = mcp.call("close", task_id=task)
    lab.peers.wait_gate("dsh", "body-ended")
    actions = eventually(lambda: details(mcp, task, "actions"),
                         lambda data: error in field_values(data, "raw_error"))
    assert first["action_id"] in field_values(actions, "action_id")
    interim = mcp.call("status", task_id=task)
    assert not interim["native_session_closed"] and not interim["prompt_terminal"]

    lab.peers.release("dsh", "body-ended")
    old = settled(mcp, task)
    second = mcp.call("close", task_id=task)
    assert second["action_id"] == first["action_id"]
    if proof:
        peer_done(lab, "dsh")
        latest = eventually(lambda: mcp.call("status", task_id=task),
                            lambda head: head["native_session_closed"])
        assert latest["prompt_terminal"] and latest["stop_reason"] == "end_turn"
        assert second["delivery"]["attempt_no"] > first["delivery"]["attempt_no"]
        assert not second["replayed"]
    else:
        assert second["delivery"]["attempt_no"] == first["delivery"]["attempt_no"]
        assert second["replayed"] and not second["native_session_closed"]
    assert len(lab.peers.received("dsh", method=close_method)) == (2 if proof else 1)
    _, answer = pages(mcp, "result", task_id=task, turn_id=old["turn_id"])
    assert answer == "preserved partial answer"
    assert not lab.peers.received("dsh", method="session/cancel")


def test_blocked_stdout_and_wait_do_not_block_native_cancel(lab):
    first_session = native_session("kimi")
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=first_session) + [
        prompt(first_session, "held"), {"gate": "no-terminal"},
        chunk("kimi", first_session, "late"), native_result("held", stopReason="end_turn"),
    ])
    session = native_session("dsh")
    lab.peers.plan("dsh", startup_steps("dsh", lab.workspace, session_id=session) + [
        prompt(session, "running"), native_recv("session/cancel", {"sessionId": session}),
        native_result("running", stopReason="cancelled"),
    ])
    mcp = lab.serve()
    connection = mcp.call("info")["connection_id"]
    kimi = accepted(mcp.dispatch("kimi"), "kimi")["task_id"]
    dsh = accepted(mcp.dispatch("dsh"), "dsh")["task_id"]
    lab.peers.wait_gate("kimi", "no-terminal")
    lab.peers.wait_for("dsh", lambda e: e["event"] == "recv" and e["message"].get("method") == "session/prompt")
    data = lab.workspace / "large.txt"
    data.write_text("🙂" * 16000, encoding="utf-8")

    waiter = mcp.begin_call("wait", task_id=kimi, seconds=3)
    artifact_calls = [mcp.begin_call("artifact", task_id=kimi, relative_path=data.name, limit=16000)
                      for _ in range(24)]
    # Do not drain stdout until the peer has observed the unrelated cancel.
    assert select.select([mcp.process.stdout], [], [], 1)[0], "no large reply reached stdio"
    cancel = mcp.begin_call("cancel", task_id=dsh)
    lab.peers.wait_for("dsh", lambda e: e["event"] == "recv" and e["message"].get("method") == "session/cancel",
                       timeout=2)

    def published_artifacts():
        [(count,)] = db_read(lab, """
            SELECT count(*) FROM call_audit
            WHERE tool='artifact' AND connection_id=? AND published_seq IS NOT NULL
        """, (connection,))
        return count

    assert published_artifacts() < len(artifact_calls)
    assert mcp.receive_call(cancel)["cancel_requested"]
    assert all(len(mcp.receive_call(call)["text"]) == 16000 for call in artifact_calls)
    eventually(published_artifacts, lambda count: count == len(artifact_calls))
    assert settled(mcp, dsh, stop="cancelled")["native_stop_confirmed"]
    lab.peers.release("kimi", "no-terminal")
    observation = mcp.receive_call(waiter)
    assert observation["task_id"] == kimi
    assert not lab.peers.received("kimi", method="session/cancel")


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_native_disconnect_preserves_old_terminal_and_leaves_current_unsettled(lab, provider):
    session = native_session(provider)
    lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session) + [
        prompt(session, "original"), chunk(provider, session, "first answer"),
        native_result("original", stopReason="end_turn"),
        prompt(session, "disconnected"), chunk(provider, session, "partial", message="later"),
        {"raw_hex": "7b226a736f6e727063223a"}, {"close_stdout": True}, {"gate": "after-disconnect"},
    ])
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch(provider), provider)
    task = receipt["task_id"]
    first = settled(mcp, task)
    started = accepted(mcp.call("followup", task_id=task, instruction="next question", request_key="second"),
                       provider)
    lost = eventually(
        lambda: mcp.call("status", task_id=task),
        lambda head: head.get("state") in {"unknown", "interrupted"},
    )
    assert lost["operation_id"] == started["operation_id"]
    assert not lost["prompt_terminal"] and lost["terminal_kind"] is None and lost["stop_reason"] is None
    assert not lost["native_stop_confirmed"] and not lost["native_session_closed"]
    assert lost["turn_id"] != first["turn_id"]
    mixed = mcp.call("wait", tasks=[ref(first), ref(lost)], seconds=0)
    assert ref(mixed["completed"][0]) == ref(first)
    assert ref(mixed["unknown"][0]) == ref(lost)
    if lost["state"] == "interrupted":
        assert mixed["unknown"][0]["observation_end_basis"]
    _, prior = pages(mcp, "result", task_id=task, turn_id=first["turn_id"])
    assert prior == "first answer"
    after = mcp.call("followup", task_id=task, instruction="next question", request_key="second")
    assert after["replayed"] and after["operation_id"] == started["operation_id"]
    assert len(lab.peers.received(provider, method="session/prompt")) == 2
    assert not lab.peers.events(provider, connection=2)


def test_mcp_eof_bounds_wait_without_issuing_native_control(lab):
    session = native_session("kimi")
    lab.peers.plan("kimi", startup_steps("kimi", lab.workspace, session_id=session) + [
        prompt(session, "live"), chunk("kimi", session, "visible"), {"gate": "still-live"},
    ])
    owner = lab.serve()
    receipt = accepted(owner.dispatch(), "kimi")
    task = receipt["task_id"]
    lab.peers.wait_gate("kimi", "still-live")
    live = eventually(lambda: owner.call("status", task_id=task),
                      lambda head: head.get("answer_characters") == len("visible"))
    wait_id = owner.begin_call("wait", tasks=[ref(live)], seconds=25)
    assert owner.close() == 0
    for sent in owner.pending:
        if sent["id"] == wait_id:
            head = json.loads(sent["result"]["content"][0]["text"])
            assert head.get("observation_stopped") or head.get("unknown"), head
            assert head.get("completed") == []
    rival = lab.serve()
    saved = rival.call("status", task_id=task)
    assert ref(saved) == ref(live)
    assert not saved["prompt_terminal"] and not saved["native_stop_confirmed"]
    _, partial = pages(rival, "result", task_id=task, turn_id=live["turn_id"])
    assert partial == "visible"
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert not lab.peers.received("kimi", method="session/cancel")
