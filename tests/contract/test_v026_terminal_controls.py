"""Read original receipts while a retiring writer still holds the task lock."""

import pytest

from fixtures.hosts.interaction_wire import permission, selected, waiting
from mcp_cases import (
    accepted, chunk, db_read, details, eventually, native_recv, native_result, plan_acp_resume, prompt, ref, refused,
    retired, settled,
)
from peers.codex_frames import THREAD_ID, TURN_ID, callback_step, frame, history_steps, terminal_turn, turn_steps
from peers.control import startup_steps
from tests.contract.test_v026_agy_respond import _start as agy_start
from unit.codex_service_cases import child_probe, finish_turn, opening, serve_codex, terminal_frame


def retirement_probe(lab, provider, entered, release, *, claim=None, epoch=1):
    source = f"""
        from pathlib import Path
        from time import monotonic, sleep

        def hold(entered, release):
            Path(entered).touch()
            deadline = monotonic() + 25
            while not Path(release).exists():
                assert monotonic() < deadline, 'test did not release the hold'
                sleep(.01)
    """
    source += f"""
        from chancery.tasks.modeb_controller import ModeBController
        from chancery.tasks.modeb import ModeBTaskService
        retire = ModeBController._record_retirement
        poll = ModeBController._poll

        def finish(self, shutdown):
            if self.provider == {provider!r} and self.epoch == {epoch} and self.current.operation_id in self._terminal:
                hold({str(entered)!r}, {str(release)!r})
            return retire(self, shutdown)

        def retire_terminal(self):
            if self.provider == "codex" and self.current.operation_id in self._terminal and not self._codex_pending_answer:
                self.retire_when_idle.set()
                return
            return poll(self)
        ModeBController._record_retirement = finish
        ModeBController._poll = retire_terminal
        """
    if claim is not None:
        arm, before_claim, allow_claim = claim
        source += f"""
        from threading import Lock
        lock = Lock()
        call = ModeBTaskService.call
        def before_control(self, tool, args, audit=None):
            if tool in ("followup", "close", "respond") and Path({str(arm)!r}).exists():
                with lock:
                    pause = not Path({str(before_claim)!r}).exists()
                    if pause:
                        Path({str(before_claim)!r}).touch()
                if pause:
                    hold({str(before_claim)!r}, {str(allow_claim)!r})
            return call(self, tool, args, audit)
        ModeBTaskService.call = before_control
        check = ModeBTaskService._check_control_target
        def before_cancel(self, row, kind):
            if Path({str(arm)!r}).exists() and not Path({str(before_claim)!r}).exists():
                hold({str(before_claim)!r}, {str(allow_claim)!r})
            return check(self, row, kind)
        ModeBTaskService._check_control_target = before_cancel
        """
    return child_probe(lab, source, name="terminal-control-probe")


def plan_turn(lab, provider, prior_cancel):
    gate = {"gate": "finish-original"}
    if provider == "codex":
        steps = [*opening(lab), *turn_steps()]
        method = "turn/interrupt"
        if prior_cancel:
            steps += [
                {"recv": {"method": method, "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
                 "capture_id": "interrupt"},
                {"send": {"result": {}}, "reply_to": "interrupt"},
                gate,
                *history_steps(lab.workspace, items={TURN_ID: [[]]}),
                terminal_frame(terminal_turn(status="interrupted")),
            ]
        else:
            steps += [gate, *finish_turn(lab)]
    else:
        session, method = "offline-original", "session/cancel"
        startup = agy_start(lab, session) if provider == "agy" else startup_steps(
            provider, lab.workspace, session_id=session,
        )
        steps = [*startup, prompt(session, "original")]
        if prior_cancel:
            steps.append(native_recv(method, {"sessionId": session}))
        stop = "cancelled" if prior_cancel else "end_turn"
        steps += [gate, chunk(provider, session, "Original answer"), native_result("original", stopReason=stop)]
    lab.peers.plan(provider, steps)
    return method


def held_terminal(lab, mcp, receipt, entered):
    eventually(entered.exists, bool)
    head = mcp.call("status", task_id=receipt["task_id"])
    assert head["operation_id"] == receipt["operation_id"] and head["turn_id"], head
    assert head["prompt_terminal"] and head["terminal_kind"] in ("completed", "cancelled", "interrupted"), head
    assert db_read(lab, """
        SELECT b.turn_id,b.terminal_kind,c.state FROM turn b JOIN operation o ON o.id=b.op
        JOIN task t ON t.id=o.task JOIN capacity c ON c.op=o.id WHERE o.provider=? AND t.task_id=? AND o.operation_id=?
    """, (head["provider"], head["task_id"], head["operation_id"])) == [
        (head["turn_id"], head["terminal_kind"], "released")]
    from mcp_cases import released_owner
    assert not released_owner(lab, head["task_id"], details(mcp, head["task_id"], "resource")["attachment"]["owner_epoch"])
    return head


def assert_terminal_cancel(reply, original, action=None):
    assert ref(reply) == ref(original)
    if action is None:
        refused(reply, "task_not_active")
    else:
        assert "code" not in reply and reply["replayed"]
        assert reply["action_id"] == action["action_id"]
        assert reply["write_status"] == "written"


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy", "codex"])
def test_refused_controls_keep_the_live_operation_and_turn(lab, enable_agy, provider):
    rival = lab.serve()
    method = plan_turn(lab, provider, False)
    owner = serve_codex(lab) if provider == "codex" else lab.serve()
    selection = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt = accepted(owner.dispatch(provider, **selection), provider)
    task = receipt["task_id"]
    lab.peers.wait_gate(provider, "finish-original")
    original = eventually(lambda: owner.call("status", task_id=task),
                          lambda head: head.get("turn_id") and not head["prompt_terminal"])
    arguments = {"task_id": task, "request_key": "refused-control", "instruction": "Do not write another prompt"}
    try:
        replies = [
            (rival.call("cancel", task_id=task), "owner_conflict"),
            (rival.call("close", task_id=task), "owner_conflict"),
            (rival.call("followup", **arguments), "owner_conflict"),
            (owner.call("followup", **arguments), "task_not_ready"),
            (rival.call("steer", **arguments), "turn_not_active" if provider == "codex" else "unsupported_provider"),
        ]
        for reply, code in replies:
            refused(reply, code)
            assert ref(reply) == ref(original)
            assert "request_id" not in reply
        assert not lab.peers.received(provider, method=method)
        assert not lab.peers.received(provider, method="session/close")
        assert not lab.peers.received(provider, method="turn/steer")
        assert not lab.peers.events(provider, connection=2)
    finally:
        lab.peers.release(provider, "finish-original")
    if provider == "codex":
        eventually(lambda: owner.call("status", task_id=task), lambda head: head["final"])
        assert owner.close() == 0
        retired(lab, rival, task)
        assert rival.close() == 0
    else:
        retired(lab, owner, task)
        assert rival.close() == owner.close() == 0


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy", "codex"])
@pytest.mark.parametrize("prior_cancel", [False, True], ids=["no-action", "replay-action"])
def test_terminal_cancel_reads_without_owning_retiring_controller(lab, enable_agy, provider, prior_cancel):
    entered, release = (lab.directory / name for name in ("retirement-entered", "retirement-release"))
    env = retirement_probe(lab, provider, entered, release)
    method = plan_turn(lab, provider, prior_cancel)
    owner = serve_codex(lab, env=env) if provider == "codex" else lab.serve(env=env)
    selection = {"model": "gemini-4-neon"} if provider == "agy" else {}
    receipt = accepted(owner.dispatch(provider, **selection), provider)
    task = receipt["task_id"]
    lab.peers.wait_for(provider, lambda row: row["event"] == "recv"
                       and row["message"].get("method") in {"session/prompt", "turn/start"})
    rival = lab.serve()
    refused(rival.call("cancel", task_id=task), "owner_conflict")
    action = owner.call("cancel", task_id=task) if prior_cancel else None
    if action is not None:
        assert action["write_status"] == "written", action
    lab.peers.wait_gate(provider, "finish-original")
    try:
        lab.peers.release(provider, "finish-original")
        original = held_terminal(lab, owner, receipt, entered)
        for client in (owner, rival):
            assert_terminal_cancel(client.call("cancel", task_id=task), original, action)
            [completed] = client.call("wait", tasks=[ref(original)], seconds=0)["completed"]
            assert ref(completed) == ref(original) and completed["prompt_terminal"]
            [listed] = client.call("tasks", provider=provider)["tasks"]
            assert ref(listed) == ref(original) and listed["prompt_terminal"]
            [turn] = details(client, task, "turns", turn_id=original["turn_id"])
            assert ref(turn) == ref(original) and turn["terminal_kind"] == original["terminal_kind"]
            resource = details(client, task, "resource", limit=16000)
            assert "retirement" not in resource
        assert len(lab.peers.received(provider, method=method)) == int(prior_cancel)
        assert not lab.peers.events(provider, connection=2)
    finally:
        release.touch()
    retired(lab, owner, task)
    assert owner.close() == 0 and rival.close() == 0


def claim_gates(lab, provider, *, epoch=1):
    entered, release, arm, before_claim, allow_claim = (
        lab.directory / name for name in ("retirement-entered", "retirement-release", "arm", "before-claim", "allow-claim")
    )
    env = retirement_probe(lab, provider, entered, release, claim=(arm, before_claim, allow_claim), epoch=epoch)
    return env, entered, release, arm, before_claim, allow_claim


def plan_kimi_followup(lab):
    session = "offline-original"
    plan_acp_resume(lab, "kimi", session, [
        prompt(session, "followup", "Next turn"), {"gate": "finish-followup"},
        chunk("kimi", session, "Followup answer"), native_result("followup", stopReason="end_turn"),
    ])


@pytest.mark.parametrize("boundary", ["retired-worker", "foreign-lock", "newer-turn"])
def test_cancel_rereads_the_pinned_terminal_when_it_arrives_during_claim(lab, boundary):
    env, entered, release, arm, before_claim, allow_claim = claim_gates(lab, "kimi")
    method = plan_turn(lab, "kimi", False)
    owner = lab.serve(env=env)
    receipt = accepted(owner.dispatch("kimi"), "kimi")
    lab.peers.wait_gate("kimi", "finish-original")
    client = lab.serve(env=env) if boundary != "retired-worker" else owner
    arm.touch()
    call = client.begin_call("cancel", task_id=receipt["task_id"])
    try:
        eventually(before_claim.exists, bool)
        lab.peers.release("kimi", "finish-original")
        original = held_terminal(lab, owner, receipt, entered)
        if boundary == "newer-turn":
            release.touch()
            retired(lab, owner, receipt["task_id"])
            plan_kimi_followup(lab)
            newer = accepted(owner.call("followup", task_id=receipt["task_id"], request_key="next",
                                        instruction="Next turn"), "kimi")
            lab.peers.wait_gate("kimi", "finish-followup", connection=2)
            assert owner.call("status", task_id=receipt["task_id"])["operation_id"] == newer["operation_id"]
        allow_claim.touch()
        assert_terminal_cancel(client.receive_call(call), original)
        assert not lab.peers.received("kimi", method=method)
        assert not lab.peers.received("kimi", connection=2, method=method)
        if boundary != "newer-turn":
            assert not lab.peers.events("kimi", connection=2)
    finally:
        allow_claim.touch()
        release.touch()
    if boundary == "newer-turn":
        lab.peers.release("kimi", "finish-followup", connection=2)
        assert settled(owner, receipt["task_id"])["operation_id"] == newer["operation_id"]
        retired(lab, owner, receipt["task_id"], epoch=2)
    else:
        retired(lab, owner, receipt["task_id"])
    if client is not owner:
        assert client.close() == 0
    assert owner.close() == 0


def test_followup_reuses_admission_committed_during_retirement_race(lab):
    env, entered, release, arm, before_claim, allow_claim = claim_gates(lab, "kimi", epoch=2)
    plan_turn(lab, "kimi", False)
    plan_kimi_followup(lab)
    mcp = lab.serve(env=env)
    task = accepted(mcp.dispatch("kimi"), "kimi")["task_id"]
    lab.peers.wait_gate("kimi", "finish-original")
    lab.peers.release("kimi", "finish-original")
    settled(mcp, task)
    retired(lab, mcp, task)
    arguments = {"task_id": task, "request_key": "next", "instruction": "Next turn"}
    arm.touch()
    replay = mcp.begin_call("followup", **arguments)
    try:
        eventually(before_claim.exists, bool)
        accepted_first = accepted(mcp.call("followup", **arguments), "kimi")
        lab.peers.wait_gate("kimi", "finish-followup", connection=2)
        lab.peers.release("kimi", "finish-followup", connection=2)
        original = held_terminal(lab, mcp, accepted_first, entered)
        allow_claim.touch()
        receipt = mcp.receive_call(replay)
        assert "code" not in receipt and receipt["replayed"], receipt
        assert ref(receipt) == ref(original)
        assert len(lab.peers.received("kimi", connection=2, method="session/prompt")) == 1
        assert not lab.peers.events("kimi", connection=3)
    finally:
        allow_claim.touch()
        release.touch()
    retired(lab, mcp, task, epoch=2)
    assert mcp.close() == 0


@pytest.mark.parametrize(("tool", "provider"), [("close", "dsh"), ("respond", "kimi")])
def test_control_replays_receipt_committed_during_retirement_race(lab, tool, provider):
    env, entered, release, arm, before_claim, allow_claim = claim_gates(lab, provider)
    session = "offline-original"
    steps = [*startup_steps(provider, lab.workspace, session_id=session), prompt(session, "original")]
    if tool == "close":
        steps.append(native_recv("session/close", {"sessionId": session}, capture_id="close"))
    else:
        steps.extend(permission(session, {"command": "printf offline"}, identity=0))
        steps.append(selected(0, "reject"))
    steps += [chunk(provider, session, "Original answer"), native_result("original", stopReason="end_turn")]
    if tool == "close":
        steps.append(native_result("close"))
    lab.peers.plan(provider, steps)
    mcp = lab.serve(env=env)
    accepted_first = accepted(mcp.dispatch(provider), provider)
    task = accepted_first["task_id"]
    lab.peers.wait_for(provider, lambda row: row["event"] == "recv" and row["message"].get("method") == "session/prompt")
    arguments = {"task_id": task}
    if tool == "respond":
        _, request = waiting(mcp, task, "permission")
        arguments.update(request_id=request["request_id"], option_id="reject",
                         review_sha256=request["review_sha256"], source_snapshot_sha256=request["source_snapshot_sha256"])
    arm.touch()
    replay = mcp.begin_call(tool, **arguments)
    try:
        eventually(before_claim.exists, bool)
        won = mcp.call(tool, **arguments)
        assert "code" not in won and won["write_status"] == "written", won
        original = held_terminal(lab, mcp, accepted_first, entered)
        allow_claim.touch()
        reply = mcp.receive_call(replay)
        assert "code" not in reply and reply["replayed"], reply
        assert ref(reply) == ref(original) and reply["action_id"] == won["action_id"]
        if tool == "close":
            assert reply["task_closed"] and reply["native_close"] == "closed"
            assert len(lab.peers.received(provider, method="session/close")) == 1
        else:
            replies = [frame for frame in lab.peers.received(provider) if "result" in frame]
            assert len(replies) == 1 and replies[0]["id"] == 0
        assert not lab.peers.events(provider, connection=2)
    finally:
        allow_claim.touch()
        release.touch()
    retired(lab, mcp, task)
    assert mcp.close() == 0


@pytest.mark.parametrize(("provider", "cross_owner"), [
    pytest.param("codex", False, id="codex"),
    pytest.param("kimi", False, id="kimi"),
    pytest.param("codex", True, id="codex-cross-owner"),
])
def test_closed_callback_refusal_does_not_wait_for_retirement(lab, provider, cross_owner):
    entered, release = (lab.directory / name for name in ("retirement-entered", "retirement-release"))
    env = retirement_probe(lab, provider, entered, release)
    gate = {"gate": "finish-original"}
    rival = None
    if cross_owner:
        first_read, proceed = (lab.directory / name for name in ("after-request-read", "release-request-read"))
        rival = serve_codex(lab, env=child_probe(lab, f"""
            from chancery.permissions import modeb as replies
            from pathlib import Path
            from time import monotonic, sleep

            check = replies.prior_reply

            def hold_after_read(db, ref, request_id, args):
                result = check(db, ref, request_id, args)
                Path({str(first_read)!r}).touch()
                deadline = monotonic() + 15
                while not Path({str(proceed)!r}).exists():
                    assert monotonic() < deadline
                    sleep(.01)
                return result

            replies.prior_reply = hold_after_read
        """, name="callback-first-read"))
    if provider == "codex":
        question = callback_step("question-nonblocking-request", workspace=lab.workspace, rpc_id=0)
        lab.peers.plan("codex", [*opening(lab), *turn_steps(), question, gate, *finish_turn(lab)])
        decision = {"content": frame("question-answer")["result"]}
        mcp = serve_codex(lab, env=env)
    else:
        session = "offline-original"
        lab.peers.plan("kimi", [
            *startup_steps("kimi", lab.workspace, session_id=session), prompt(session, "original"),
            *permission(session, {"command": "printf offline"}, identity=0), gate,
            native_result("original", stopReason="end_turn"),
        ])
        decision = {"option_id": "reject"}
        mcp = lab.serve(env=env)
    receipt = accepted(mcp.dispatch(provider), provider)
    task = receipt["task_id"]
    live = eventually(lambda: mcp.call("status", task_id=task), lambda head: head.get("pending_requests"))
    [request] = live["pending_requests"]
    args = {"task_id": task, "request_id": request["request_id"], **decision}
    try:
        if rival is not None:
            call = rival.begin_call("respond", **args)
            eventually(first_read.exists, bool)
        lab.peers.release(provider, "finish-original")
        original = held_terminal(lab, mcp, receipt, entered)
        if rival is not None:
            proceed.touch()
            crossing = rival.receive_call(call)
            refused(crossing, "binding_mismatch")
            assert ref(crossing) == ref(live) and crossing["request_id"] == request["request_id"]
            unknown = rival.call("respond", **(args | {"request_id": "unbound-request"}))
            refused(unknown, "binding_mismatch")
            assert unknown["task_id"] == task and unknown["request_id"] == "unbound-request"
            assert "operation_id" not in unknown and "turn_id" not in unknown
        body = (rival or mcp).call("respond", **args)
        refused(body, "binding_mismatch")
        assert ref(body) == ref(live) and body["request_id"] == request["request_id"]
        assert ref(original) == ref(live)
        assert not [f for f in lab.peers.received(provider) if "method" not in f]
        assert not lab.peers.events(provider, connection=2)
        if rival is not None:
            assert len(lab.peers.received(provider, method="turn/start")) == 1
    finally:
        if rival is not None:
            proceed.touch()
        release.touch()
    retired(lab, mcp, task)
    assert mcp.close() == 0
    if rival is not None:
        assert rival.close() == 0
