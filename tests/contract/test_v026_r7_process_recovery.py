"""Exercise the original R6/R7 review cases through the offline MCP entry."""

from contextlib import closing
import json
import os
from time import sleep
from textwrap import dedent

import pytest

from chancery.native.process import ProcessExit, owned_process_state, process_exit_state
from chancery.state import State
from chancery.state.policy_file import INITIAL_POLICY, write_policy
from tests.contract.mcp_cases import accepted, db_read, eventually, native_recv, native_result, prompt, ref, settled
from tests.contract.test_v026_crash_recovery import (
    _acp_start, _crash_codex, _defer_codex_answer_rechecks, _released, _written_head,
)
from tests.contract.v024_cases import connect, leave_original_process_unverified
from tests.peers.codex_frames import THREAD_ID, TURN_ID, history_steps, initialize_steps, terminal_turn, turn_steps
from tests.peers.control import BINARIES
from tests.unit.codex_service_cases import SECOND_TURN, head_when, opening, verify_peer_child


def single_slot(lab):
    with closing(State(lab.root)):
        write_policy(lab.root, INITIAL_POLICY + b"\n[delegation]\nmax_active=1\n")


def options(provider):
    return {"model": "gemini-4-neon"} if provider == "agy" else {}


def slot(lab, op):
    return db_read(lab, "SELECT state FROM v026_capacity WHERE operation_id=?", (op,))[0][0]


def wrapper(lab, provider, body):
    path = lab.directory / f"review-{provider}"
    path.write_text("#!/usr/bin/env -S python3 -S -B\n" + dedent(f"""
        import os
        from pathlib import Path
        import subprocess
        import sys
        import time
        root = Path(__file__).parent
        sys.path.insert(0, {str(BINARIES[provider].parent)!r})
        from peer import Peer, PROVIDERS, main
        provider = {provider!r}
        if provider == "agy" and sys.argv[1:] == ["models"]:
            os.execv({str(BINARIES[provider])!r}, [{str(BINARIES[provider])!r}, "models"])
        if sys.argv[1:] != PROVIDERS[provider][1] or (root / "started").exists():
            raise SystemExit(main(provider))
    """) + dedent(body))
    path.chmod(0o700)
    return path


def gated_writer(lab, provider):
    return wrapper(lab, provider, """
        (root / "started").touch()
        class AwaitStop(Peer):
            def wait_gate(self, gate):
                if gate == "await-stop":
                    self.record("gate_waiting", gate=gate)
                    deadline = time.monotonic() + 20
                    while not (root / "finish-work").exists() and time.monotonic() < deadline:
                        time.sleep(.02)
                    return
                return super().wait_gate(gate)
        raise SystemExit(main(provider, peer_factory=AwaitStop))
    """)


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_duplicate_acp_state(lab, enable_agy, provider):
    session = f"duplicate-{provider}"
    def update(kind, **fields):
        return {"send": {"jsonrpc": "2.0", "method": "session/update",
                         "params": {"sessionId": session, "update": {"sessionUpdate": kind, **fields}}}}
    active = update("tool_call_update", toolCallId="review-tool", status="in_progress")
    done = update("tool_call_update", toolCallId="review-tool", status="completed")
    mode = update("current_mode_update", currentModeId="default")
    lab.peers.plan(provider, [*_acp_start(lab, provider, session), prompt(session, "old"),
                              active, {"gate": "repeat"}, active, mode, mode, done, done,
                              native_recv("session/cancel", {"sessionId": session}),
                              native_result("old", stopReason="cancelled")])
    mcp = connect(lab)
    original = accepted(mcp.dispatch(provider, **options(provider)), provider)
    task = original["task_id"]
    lab.peers.wait_gate(provider, "repeat")
    before = eventually(lambda: mcp.call("status", task_id=task), lambda h: bool(h["native_start_evidence"]))
    lab.peers.release(provider, "repeat")
    after = eventually(lambda: mcp.call("status", task_id=task), lambda h: any(
        t.get("status") == "completed" for t in (h.get("progress") or {}).get("recent_tools", [])
    ))
    assert ref(before) == ref(after) and before["native_start_evidence"] == after["native_start_evidence"]
    assert not after["prompt_terminal"]
    cancel = mcp.call("cancel", task_id=task)
    end = settled(mcp, task, stop="cancelled")
    assert ref(cancel) == ref(end) == ref(before) and cancel["action_id"]
    assert end["native_start_evidence"] == before["native_start_evidence"]
    assert len(lab.peers.received(provider, method="session/cancel")) == 1
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert slot(lab, original["operation_id"]) == "released"


def test_codex_writer_with_idle_child(lab):
    single_slot(lab)
    peer = wrapper(lab, "codex", """
        (root / "started").touch()
        with subprocess.Popen([sys.executable, "-S", "-c", "import sys; sys.stdin.buffer.read()"],
                              stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as helper:
            (root / "helper").write_text(str(helper.pid))
            try:
                result = main(provider)
            finally:
                helper.stdin.close()
        raise SystemExit(result)
    """)
    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    owner = connect(lab, "--codex-binary", peer)
    receipt = accepted(owner.dispatch("codex"), "codex")
    head = head_when(owner, receipt, lambda h: bool(h["native_start_evidence"]))
    task, op = receipt["task_id"], receipt["operation_id"]
    [(launcher, bound)] = db_read(lab, """
        SELECT json_extract(t.head_json,'$.writer_process_identity'),
               json_extract(n.native_binding_json,'$.writer_process_identity')
        FROM codex_task t JOIN codex_task_turn n USING(task_id) WHERE n.operation_id=?
    """, (op,))
    launcher = json.loads(launcher)
    assert owned_process_state(launcher) is ProcessExit.ALIVE
    first = lab.peers.wait_for("codex", lambda e: e["event"] == "start")["pid"]
    helper = verify_peer_child(int((lab.directory / "helper").read_text()), first)
    assert first == launcher["pid"] and os.getpgid(helper["pid"]) == first
    assert owner.kill() < 0
    lab.peers.wait_for("codex", lambda e: e["event"] == "exit")
    eventually(lambda: process_exit_state(helper), lambda s: s is ProcessExit.EXITED)
    eventually(lambda: owned_process_state(launcher), lambda s: s is ProcessExit.EXITED)
    live = terminal_turn(status="inProgress", completed_at=False)
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[live]], other_process=True)],
                   connection=2)
    reader = connect(lab, "--codex-binary", peer, env=_defer_codex_answer_rechecks(lab, op))
    _released(lab, task)
    [end] = reader.call("tasks", provider="codex")["tasks"]
    assert ref(head) == ref(end)
    state = slot(lab, op)
    if state == "held":
        denied = reader.dispatch("codex", key="new")
        assert denied["code"] == "capacity_reached"
        reason = denied["occupants"][0]["reason"]
    else:
        reason = None
    print(f" writer_exit=verified helper_exit=verified turn_identity_present={bound is not None}"
          f" native_stop={end['prompt_terminal']} slot={state} reason={reason}")
    assert (end["prompt_terminal"], state) == (True, "released")


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_acp_running_stdio_child(lab, enable_agy, provider):
    single_slot(lab)
    peer = wrapper(lab, provider, """
        if os.environ.get("REVIEW_NATIVE_CHILD"):
            class WorkingPeer(Peer):
                def wait_gate(self, gate):
                    if gate == "working":
                        self.record("gate_waiting", gate=gate)
                        deadline = time.monotonic() + 20
                        while not (root / "finish-work").exists() and time.monotonic() < deadline:
                            time.sleep(.02)
                        (root / "finished-work").touch()
                        return
                    return super().wait_gate(gate)
            raise SystemExit(main(provider, peer_factory=WorkingPeer))
        child = subprocess.Popen([sys.executable, "-S", __file__, *sys.argv[1:]], process_group=0,
                                 env={**os.environ, "REVIEW_NATIVE_CHILD":"1"})
        deadline = time.monotonic() + 20
        while child.poll() is None and not (root / "finish-launcher").exists() and time.monotonic() < deadline:
            time.sleep(.02)
        raise SystemExit(0)
    """)
    session = f"wrapper-{provider}"
    lab.peers.plan(provider, [*_acp_start(lab, provider, session), prompt(session, "old"), {"gate": "working"}])
    owner = connect(lab, f"--{provider}-binary", peer)
    original = accepted(owner.dispatch(provider, **options(provider)), provider)
    try:
        lab.peers.wait_gate(provider, "working")
        head = _written_head(owner, original)
        [(stored,)] = db_read(lab, "SELECT json_extract(native_binding_json,'$.writer_process_identity') "
                              "FROM turn WHERE operation_id=?", (original["operation_id"],))
        launcher = json.loads(stored)
        verify_peer_child(launcher["pid"], owner.process.pid)
        child = verify_peer_child(lab.peers.events(provider)[0]["pid"], launcher["pid"])
        assert os.getpgid(child["pid"]) == child["pid"] != launcher["pgid"]
        assert owned_process_state(launcher) is ProcessExit.ALIVE
        (lab.directory / "started").touch()
        assert owner.kill() < 0
        (lab.directory / "finish-launcher").touch()
        eventually(lambda: owned_process_state(launcher), lambda s: s is ProcessExit.EXITED)
        lab.peers.plan(provider, _acp_start(lab, provider, session, resume=True, configure=False), connection=2)
        reader = connect(lab, f"--{provider}-binary", peer)
        table = "SELECT owner_epoch,owner_id FROM task WHERE task_id=?"
        task = head["task_id"]
        eventually(lambda: db_read(lab, table, (task,)), lambda rows: rows == [(2, None)])
        [end] = reader.call("tasks", provider=provider)["tasks"]
        assert ref(head) == ref(end)
        assert process_exit_state(child) is ProcessExit.ALIVE and not (lab.directory / "finished-work").exists()
        state = slot(lab, head["operation_id"])
        print(f" launcher_exit=verified prompt_recipient=alive native_stop={end['prompt_terminal']}"
              f" stop_reason={end.get('stop_reason')} slot={state}")
        assert (end["prompt_terminal"], state) == (False, "held")
        child_group = child | {"pgid": child["pid"], "sid": launcher["pid"]}
        assert child_group in launcher["stdio"]["members"]
        denied = reader.dispatch("codex", key="shared-slot")
        assert denied["code"] == "capacity_reached"
        [occupant] = denied["occupants"]
        assert (occupant["task_id"], occupant["provider"], occupant["reason"]) == (
            task, provider, "original_native_process_alive",
        )
        assert denied["read"]["arguments"]["tasks"] == [{"task_id": task, "operation_id": head["operation_id"]}]
        waiting = reader.call("wait", task_id=task, seconds=0)
        assert ref(waiting) == ref(head) and not waiting["prompt_terminal"]
        assert ref(reader.call("result", task_id=task, section="resource")) == ref(head)

        cancel = reader.call("cancel", task_id=task)
        assert ref(cancel) == ref(head) and cancel["native_stop_confirmed"]
        assert process_exit_state(child) is ProcessExit.EXITED
        assert slot(lab, head["operation_id"]) == "released"
        waiting = reader.call("wait", task_id=task, seconds=0)
        resource = reader.call("result", task_id=task, section="resource")
        assert ref(waiting) == ref(resource) == ref(head)
        assert waiting["prompt_terminal"]
        assert resource["terminal_basis"] == waiting["terminal_basis"]
        assert len(lab.peers.received(provider, method="session/prompt")) == 1
        assert not lab.peers.received(provider, method="session/cancel")
    finally:
        (lab.directory / "finish-launcher").touch()
        (lab.directory / "finish-work").touch()
        if 'child' in locals():
            eventually(lambda: process_exit_state(child), lambda s: s is ProcessExit.EXITED)


@pytest.mark.parametrize("known", [False, True], ids=["legacy", "verified-exit"])
def test_another_native_turn_does_not_override_original_exit(lab, known):
    single_slot(lab)
    original = _crash_codex(lab, keep_process_identity=known)
    task, op = original["task_id"], original["operation_id"]
    if known:
        [(identity,)] = db_read(lab, "SELECT json_extract(native_binding_json,'$.writer_process_identity') "
                                "FROM codex_task_turn WHERE operation_id=?", (op,))
        assert identity is not None
        eventually(lambda: owned_process_state(json.loads(identity)), lambda s: s is ProcessExit.EXITED)
    turns = [terminal_turn(status="interrupted", completed_at=False),
             terminal_turn(SECOND_TURN, status="inProgress", completed_at=False)]
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[turns], other_process=True,
                                                               items={t["id"]: [[]] for t in turns})], connection=2)
    env = _defer_codex_answer_rechecks(lab, op) if known else None
    reader = connect(lab, codex=True, env=env)
    _released(lab, task)
    [head] = reader.call("tasks", provider="codex")["tasks"]
    assert ref(head) == ref(original) and not lab.peers.received("codex", connection=2, method="turn/interrupt")
    state = slot(lab, op)
    if state == "held":
        denied = reader.dispatch("codex", key="next")
        assert denied["code"] == "capacity_reached"
        reason = denied["occupants"][0]["reason"]
    else:
        reason = None
    print(f" original_identity_known={known} other_turn=inProgress native_stop={head['prompt_terminal']}"
          f" slot={state} reason={reason}")
    expected = (True, "released") if known else (False, "held")
    assert (head["prompt_terminal"], state) == expected


def test_other_codex_turn_does_not_prevent_rechecking_exit(lab):
    single_slot(lab)
    peer = gated_writer(lab, "codex")
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), {"gate": "await-stop"}])
    owner = connect(lab, "--codex-binary", peer)
    original = accepted(owner.dispatch("codex"), "codex")
    task, op = original["task_id"], original["operation_id"]
    end_work = lab.directory / "finish-work"
    try:
        lab.peers.wait_gate("codex", "await-stop")
        head = head_when(owner, original, lambda h: bool(h["native_start_evidence"]))
        writer = verify_peer_child(lab.peers.events("codex")[0]["pid"], owner.process.pid)
        assert owner.kill() < 0
        turns = [terminal_turn(status="interrupted", completed_at=False),
                 terminal_turn(SECOND_TURN, status="inProgress", completed_at=False)]
        history = history_steps(lab.workspace, turns=[turns], other_process=True, items={TURN_ID: [[]], SECOND_TURN: [[]]})
        lab.peers.plan("codex", [*initialize_steps(), *history], connection=2)
        reader = connect(lab, "--codex-binary", peer)
        _released(lab, task)
        [occupant] = reader.dispatch("codex", key="while-original-alive")["occupants"]
        assert (occupant["task_id"], occupant["reason"]) == (task, "native_turn_execution_unverified")
        assert process_exit_state(writer) is ProcessExit.ALIVE and slot(lab, op) == "held"

        end_work.touch()
        eventually(lambda: process_exit_state(writer), lambda s: s is ProcessExit.EXITED)
        resource = eventually(lambda: reader.call("result", task_id=task, section="resource"),
                              lambda body: bool(body.get("terminal_basis")))
        assert ref(resource) == ref(head) and resource["terminal_basis"]["reason"] == "original_native_process_exited"
        assert reader.call("wait", task_id=task, seconds=0)["terminal_kind"] == "native_stop"
        assert slot(lab, op) == "released"
        assert not lab.peers.received("codex", method="turn/interrupt")
    finally:
        end_work.touch()
        if "writer" in locals():
            eventually(lambda: process_exit_state(writer), lambda s: s is ProcessExit.EXITED)


@pytest.mark.parametrize(("provider", "process_known"), [
    pytest.param("kimi", True, id="kimi"),
    pytest.param("dsh", True, id="dsh"),
    pytest.param("agy", True, id="agy"),
    pytest.param("codex", True, id="codex"),
    pytest.param("kimi", False, id="kimi-legacy"),
    pytest.param("codex", False, id="codex-legacy"),
])
def test_cancel_previous_request_without_native_stop(lab, enable_agy, provider, process_known):
    single_slot(lab)
    peer = gated_writer(lab, provider)
    session = f"cancel-{provider}"
    if provider == "codex":
        steps = [*opening(lab), *turn_steps(),
                 {"recv": {"method": "turn/interrupt", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
                  "capture_id": "interrupted"},
                 {"send": {"result": {}}, "reply_to": "interrupted"}]
    else:
        steps = [*_acp_start(lab, provider, session), prompt(session, "old"), native_recv("session/cancel", {"sessionId": session})]
    lab.peers.plan(provider, [*steps, {"gate": "await-stop"}])
    owner = connect(lab, f"--{provider}-binary", peer)
    raw = accepted(owner.dispatch(provider, **options(provider)), provider)
    try:
        task, op = raw["task_id"], raw["operation_id"]
        stored = head_when(owner, raw, lambda h: h["native_start_evidence"]) if provider == "codex" else _written_head(owner, raw)
        previous = owner.call("cancel", task_id=task)
        assert ref(previous) == ref(stored) and previous.get("action_id")
        lab.peers.wait_gate(provider, "await-stop")
        ident = verify_peer_child(lab.peers.events(provider)[0]["pid"], owner.process.pid)
        assert owner.kill() < 0
        assert process_exit_state(ident) is ProcessExit.ALIVE
        turns = "codex_task_turn" if provider == "codex" else "turn"
        [(stored_process,)] = db_read(lab, f"SELECT json_extract(native_binding_json,'$.writer_process_identity') "
                                      f"FROM {turns} WHERE operation_id=?", (op,))
        group = json.loads(stored_process)
        assert all(group[k] == v for k, v in ident.items()) and owned_process_state(group) is ProcessExit.ALIVE
        if not process_known:
            leave_original_process_unverified(lab, stored)
        if provider == "codex":
            live = terminal_turn(status="inProgress", completed_at=False)
            for connection in (2, 3, 4):
                history = history_steps(lab.workspace, turns=[[live]], other_process=True)
                lab.peers.plan(provider, [*initialize_steps(), *[step | {"optional_reply": True} for step in history]],
                               connection=connection)
        elif not process_known:
            lab.peers.plan(provider, _acp_start(lab, provider, session, resume=True, configure=False), connection=2)
        reader = connect(lab, f"--{provider}-binary", peer)
        table = "codex_task" if provider == "codex" else "task"
        eventually(lambda: db_read(lab, f"SELECT owner_epoch,owner_id FROM {table} WHERE task_id=?", (task,)),
                   lambda rows: rows == [(2, None)])
        [before] = reader.call("tasks", provider=provider)["tasks"]
        assert not before["prompt_terminal"] and slot(lab, op) == "held"
        cancel = reader.call("cancel", task_id=task)
        assert ref(cancel) == ref(stored)
        if not process_known:
            assert (cancel["code"], cancel["reason"], cancel["action_id"]) == (
                "recovery_unavailable", "native_process_exit_unverified", previous["action_id"],
            )
            assert not cancel.get("replayed") and not cancel.get("this_call_may_have_sent")
            assert process_exit_state(ident) is ProcessExit.ALIVE and slot(lab, op) == "held"
            return
        if cancel.get("replayed") and owned_process_state(group) is ProcessExit.ALIVE:
            sleep(1.1)  # Longer than the synchronous stop_owned_process verification deadline.
            again = reader.call("cancel", task_id=task)
            assert again.get("action_id") == cancel["action_id"]
        [end] = reader.call("tasks", provider=provider)["tasks"]
        state = slot(lab, op)
        alive = process_exit_state(ident) is ProcessExit.ALIVE
        print(f" previous_action_reused={previous['action_id'] == cancel.get('action_id')}"
              f" replayed={cancel.get('replayed')} delivery={(cancel.get('delivery') or {}).get('phase')}"
              f" original_alive={alive} native_stop={end['prompt_terminal']} slot={state}")
        assert (alive, end["prompt_terminal"], state) == (False, True, "released")
        assert cancel["action_id"] == previous["action_id"] and not cancel["replayed"]
        assert cancel["native_stop_confirmed"] and cancel["delivery"]["phase"] == "confirmed"
        assert cancel["delivery"]["attempt_no"] == previous["delivery"]["attempt_no"] + 1
        actions = "codex_action" if provider == "codex" else "action"
        [(receipt,)] = db_read(lab, f"SELECT receipt_json FROM {actions} WHERE action_id=?", (cancel["action_id"],))
        [first] = json.loads(receipt)["attempts"]
        assert first["write_status"] == "written" and first["target"]["owner_epoch"] == 1
        replay = reader.call("cancel", task_id=task)
        assert ref(replay) == ref(cancel) and replay["action_id"] == cancel["action_id"] and replay["replayed"]
        assert replay["delivery"] == cancel["delivery"]
        method = "turn/interrupt" if provider == "codex" else "session/cancel"
        assert len(lab.peers.received(provider, method=method)) == 1
    finally:
        (lab.directory / "finish-work").touch()
        if 'ident' in locals():
            eventually(lambda: process_exit_state(ident), lambda s: s is ProcessExit.EXITED)


@pytest.mark.parametrize("ending", ["peer-eof", "controller-stopped", "restart", "late-proof"])
def test_locally_ended_acp_releases_verified_writer(lab, ending):
    session = "retired-writer"
    steps = [*_acp_start(lab, "kimi", session), prompt(session, "old"),
             {"send": {"jsonrpc": "2.0", "method": "session/update", "params": {
                 "sessionId": session, "update": {"sessionUpdate": "agent_message_chunk",
                                                  "content": {"type": "text", "text": "partial"}}}}},
             {"gate": "writer-ready"}]
    if ending != "controller-stopped":
        steps.append({"exit": 0})
    lab.peers.plan("kimi", steps)
    owner = connect(lab)
    original = _written_head(owner, accepted(owner.dispatch("kimi"), "kimi"))
    op, task = original["operation_id"], original["task_id"]
    lab.peers.wait_gate("kimi", "writer-ready")
    eventually(lambda: owner.call("status", task_id=task), lambda head: head["answer_characters"] == 7)
    [(encoded,)] = db_read(lab, "SELECT native_binding_json FROM turn WHERE operation_id=?", (op,))
    binding = json.loads(encoded)
    assert binding["writer_process_identity"]["birth"]
    if ending in {"restart", "late-proof"}:
        # Withhold the bound identity until local retirement has finished.
        leave_original_process_unverified(lab, original)
    if ending == "controller-stopped":
        assert owner.close() == 0
    else:
        lab.peers.release("kimi", "writer-ready")
        eventually(lambda: db_read(lab, "SELECT owner_id FROM task WHERE task_id=?", (task,)),
                   lambda rows: rows == [(None,)])
    if ending == "restart":
        assert owner.close() == 0
    if ending in {"restart", "late-proof"}:
        assert slot(lab, op) == "held"
        with closing(State(lab.root)) as state, state.write() as db:
            db.execute("UPDATE turn SET native_binding_json=? WHERE operation_id=?", (encoded, op))
    if ending == "restart":
        owner = connect(lab)
    # Observe the ledger without triggering public recovery.
    eventually(lambda: slot(lab, op), lambda value: value == "released", timeout=10)
    if ending == "controller-stopped":
        owner = connect(lab)
    head = owner.call("status", task_id=task)
    assert ref(head) == ref(original) and head["prompt_terminal"] and head["write_status"] == "written"
    assert head["stop_reason"] == "interrupted" and head["business_outcome"]["state"] == "unknown"
    assert head["terminal_basis"]["reason"] == "original_native_process_exited"
    [(terminal, release, evidence, proof)] = db_read(lab, """
        SELECT n.kind,c.release_basis,n.evidence_json,c.release_evidence_json
        FROM v026_native_terminal n JOIN v026_capacity c USING(provider,task_id,operation_id)
        WHERE n.operation_id=?
    """, (op,))
    assert (terminal, release) == ("native_stop", "native_terminal") and evidence == proof
    assert json.loads(proof)["writer_process_identity"] == binding["writer_process_identity"]
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert not lab.peers.received("kimi", method="session/cancel")


def test_late_writer_proof_releases_previous_turn_while_followup_is_active(lab):
    session = "previous-writer"
    lab.peers.plan("kimi", [*_acp_start(lab, "kimi", session), prompt(session, "old")])
    owner = connect(lab)
    old = _written_head(owner, accepted(owner.dispatch("kimi"), "kimi"))
    task, op = old["task_id"], old["operation_id"]
    [(binding,)] = db_read(lab, "SELECT native_binding_json FROM turn WHERE operation_id=?", (op,))
    leave_original_process_unverified(lab, old)
    assert owner.kill() < 0
    lab.peers.wait_for("kimi", lambda row: row["event"] == "exit")
    lab.peers.plan("kimi", _acp_start(lab, "kimi", session, resume=True, configure=False), connection=2)
    reader = connect(lab)
    eventually(lambda: db_read(lab, "SELECT owner_epoch,owner_id FROM task WHERE task_id=?", (task,)),
               lambda rows: rows == [(2, None)])
    assert slot(lab, op) == "held"
    lab.peers.plan("kimi", [*_acp_start(lab, "kimi", session, resume=True), prompt(session, "new", "continue"),
                            {"gate": "keep-active"}, native_result("new", stopReason="end_turn")], connection=3)
    new = accepted(reader.call("followup", task_id=task, request_key="next", instruction="continue"), "kimi")
    lab.peers.wait_gate("kimi", "keep-active", connection=3)
    current_op = new["operation_id"]
    assert current_op != op
    with closing(State(lab.root)) as state, state.write() as db:
        db.execute("UPDATE turn SET native_binding_json=? WHERE operation_id=?", (binding, op))
    eventually(lambda: slot(lab, op), lambda value: value == "released", timeout=10)
    assert slot(lab, current_op) == "held"
    assert db_read(lab, "SELECT active_operation_id FROM task WHERE task_id=?", (task,)) == [(current_op,)]
    original = reader.call("result", task_id=task, turn_id=old["turn_id"])
    assert ref(original) == ref(old) and original["state"] == "interrupted"
    assert original["terminal_basis"]["owner_epoch"] == json.loads(binding)["owner_epoch"]
    lab.peers.release("kimi", "keep-active", connection=3)
    assert settled(reader, task)["operation_id"] == current_op
    assert [len(lab.peers.received("kimi", connection=i, method="session/prompt")) for i in (1, 2, 3)] == [1, 0, 1]
    assert not any(lab.peers.received("kimi", connection=i, method="session/cancel") for i in (1, 2, 3))
