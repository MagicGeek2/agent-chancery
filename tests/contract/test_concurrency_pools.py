"""Exercise the scheduling policy through MCP and scripted native stdio."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
from uuid import uuid4

import pytest

from chancery.hosts import CODEX_CEILING_BYTES
from chancery.state import State
from chancery.state.policy_file import write_policy
from fixtures.hosts.interaction_wire import callback, permission, prefix, reply, selected, terminal_steps, update
from peers.codex_frames import (
    THREAD_ID, TURN_ID, callback_step, frame, model_rerouted, resolved_step, steer_steps, terminal_turn, turn_steps,
)
from peers.control import BINARIES
from tests.contract.mcp_cases import (
    accepted, chunk, codex_evidence_rows, db_read, eventually, native_recv, native_result, refused, retired, settled,
)
from tests.contract.test_v024_codex_callbacks import callbacks, pending_callback, reply_args, unsupported_request
from tests.contract.test_v026_agy_respond import _recorded, _start
from tests.contract.test_v026_policy_repairs import _fill_capacity
from tests.contract.v024_cases import connect, dispatch_args, plan_acp
from tests.contract.v024_codex_cases import SECOND_TURN, codex_head, final_turn, opening
from tests.unit.codex_service_cases import child_probe


@pytest.fixture
def pipes(lab):
    # This fixture exercises the native protocol over portable stdio. The
    # platform-specific Darwin socket transport has its own contract tests.
    return child_probe(lab, """
        import os
        from pathlib import Path
        import subprocess

        from chancery.native import process
        from chancery.native.codex.connection import AppServer
        from chancery.permissions import projection as review_projection
        from chancery.tasks import controller as acp_controller
        from chancery.tasks.codex import CodexDriver
        from chancery.tasks.codex_controller import CodexController
        from chancery.tasks.controller import Controller
        from chancery.tasks.scheduling import InteractionPause

        process.DarwinStdioProcess = subprocess.Popen

        def assert_execution_slot(controller, operation, reason):
            with controller.state.read() as db:
                row = db.execute(
                    "SELECT pause_turn_id,resume_reason FROM v026_operation_scheduling WHERE operation_id=?",
                    (operation,),
                ).fetchone()
                if row is not None:
                    assert tuple(row) == (None, reason), tuple(row)

        codex = CodexController._send_control
        acp = Controller._send_action

        def codex_send(self, binding, send, audit):
            if getattr(getattr(send, "func", None), "__name__", None) == "respond":
                assert_execution_slot(self, binding["operation_id"], "respond")
                assert self.pause.candidate is None and not self.pause.published
            return codex(self, binding, send, audit)

        def acp_send(self, action, message, frame, audit, **kw):
            if action["kind"] in ("reply", "cancel", "close") and audit is not None:
                reason = "respond" if action["kind"] == "reply" else action["kind"]
                assert_execution_slot(self, action["operation_id"], reason)
                assert self.pause.candidate is None and not self.pause.published
            return acp(self, action, message, frame, audit, **kw)

        CodexController._send_control = codex_send
        Controller._send_action = acp_send

        if os.environ.get("FIXTURE_REVIEW_RETRY"):
            def hold_snapshot(*_args, **_kwargs):
                raise PermissionError("injected permission snapshot write failure")

            review_projection.retain = hold_snapshot

        if os.environ.get("FIXTURE_FIRST_CHECK_UNREADY"):
            blocking_request = acp_controller.blocking_request
            unready = True

            def temporarily_unproven(*args):
                global unready
                witness = blocking_request(*args)
                if witness is not None and unready:
                    unready = False
                    return None
                return witness

            acp_controller.blocking_request = temporarily_unproven

        if os.environ.get("FIXTURE_SHORT_STEER"):
            call = CodexDriver._call

            def short_steer(self, method, *args, **kwargs):
                if method != "turn/steer":
                    return call(self, method, *args, **kwargs)
                original, self._rpc_timeout = self._rpc_timeout, 0.25
                try:
                    return call(self, method, *args, **kwargs)
                finally:
                    self._rpc_timeout = original

            CodexDriver._call = short_steer

        if stream_witness := os.environ.get("FIXTURE_STREAM_WITNESS"):
            handle = CodexDriver._handle_receive
            refresh = CodexController._refresh_pause
            method = os.environ["FIXTURE_STREAM_METHOD"]
            armed = Path(stream_witness).with_suffix(".armed")

            def handle_notice(self, packet):
                result = handle(self, packet)
                if (packet.message or {}).get("method") == method and armed.exists():
                    self.fixture_notice_received = True
                return result

            def refresh_after_notice(self, driver):
                refresh(self, driver)
                if getattr(driver, "fixture_notice_received", False) and not driver.receive_pending():
                    Path(stream_witness).touch()

            CodexDriver._handle_receive = handle_notice
            CodexController._refresh_pause = refresh_after_notice

        if location := os.environ.get("FIXTURE_DRAIN_WITNESS"):
            markers = Path(location)
            pause_receive = InteractionPause.receive
            acp_receive = Controller._receive
            codex_enqueue = AppServer._enqueue

            def paused_receive(self, condition, read):
                if self.published:
                    (markers / "paused-read").touch()
                return pause_receive(self, condition, read)

            def watch_acp(self, connection, raw, message, **kwargs):
                acp_receive(self, connection, raw, message, **kwargs)
                if ((message or {}).get("result") or {}).get("stopReason") == "end_turn":
                    (markers / "terminal-read").touch()

            def watch_codex(self, packet, *, complete):
                with self._condition:
                    before = self._receive_seq
                codex_enqueue(self, packet, complete=complete)
                if (packet.message or {}).get("method") == "turn/completed":
                    with self._condition:
                        if self._receive_seq > before:
                            (markers / "terminal-read").touch()

            InteractionPause.receive = paused_receive
            Controller._receive = watch_acp
            AppServer._enqueue = watch_codex
    """)


def _policy(lab, *, max_open=20, global_active=None, pools=(), extra=""):
    lines = ["schema=1", extra]
    if global_active is not None:
        lines.extend(("[delegation]", f"max_active={global_active}"))
    if max_open is not None:
        lines.extend(("[delegation.concurrency]", f"max_open={max_open}"))
        for provider, limit, burst in pools:
            lines.extend((f"[delegation.concurrency.providers.{provider}]", f"max_active={limit}",
                          f"first_session_burst={burst}"))
    with closing(State(lab.root)):
        return write_policy(lab.root, ("\n".join(lines) + "\n").encode())


def _view(mcp):
    return mcp.call("info", section="policy", view="summary")["concurrency"]


def _slots(mcp, *, active, waiting, open_count):
    return eventually(lambda: _view(mcp), lambda view: (view["active"], view["waiting"], view["open"]) ==
                      (active, waiting, open_count), timeout=6)


def _proof(lab, task):
    [row] = db_read(lab, """
        SELECT pause_turn_id,pause_request_id,pause_generation,pause_kind,resume_reason
        FROM v026_operation_scheduling WHERE operation_id=?
    """, (task["operation_id"],))
    return row


def _codex_waiting_turn(lab):
    # Finish the turn's configuration read before the blocking callback.
    # Its reply is a separate native packet, so it would invalidate the proof.
    read = frame("thread-read-result", workspace=lab.workspace)
    read.pop("id")
    return [
        *opening(lab), *turn_steps(),
        {"recv": {"method": "thread/read", "params": {"threadId": THREAD_ID}}, "capture_id": "turn-config"},
        {"send": read, "reply_to": "turn-config"},
    ]


@pytest.mark.parametrize("kind", ["command", "question"])
def test_codex_respond_reclaims_execution_when_all_layers_are_full(lab, pipes, kind):
    revision = _policy(lab, max_open=2, global_active=1, pools=(("codex", 1, 0),))
    requests, answer = callbacks(lab, kind)
    method = requests[-1]["send"]["method"]
    lab.peers.plan("codex", [
        *_codex_waiting_turn(lab), *requests,
        {"recv": {"id": 0, "result": answer}, "exact": True},
        {"gate": "response-written"}, *final_turn(lab),
    ])
    second_thread = str(uuid4())
    lab.peers.plan("codex", [
        *opening(lab, thread_id=second_thread), *turn_steps(thread_id=second_thread, turn_id=SECOND_TURN),
        {"gate": "other-executing"}, *final_turn(lab, thread_id=second_thread, turn_id=SECOND_TURN),
    ], connection=2)
    mcp = connect(lab, codex=True, env=pipes)
    other = connect(lab, codex=True, env=pipes)
    original = accepted(mcp.dispatch("codex", key="requesting"), "codex")
    head, pending = pending_callback(mcp, original, method)
    view = _slots(other, active=0, waiting=1, open_count=1)
    assert view["providers"]["codex"]["regular_available"] == 1
    assert _proof(lab, original)[:4] == (head["turn_id"], pending["request_id"], pending["generation"], pending["kind"])
    proof = _proof(lab, original)
    bad_reply = ({"option_id": "not-offered"} if kind == "command" else {"content": {"answers": {"unknown": {}}}})
    refused(mcp.call("respond", **(reply_args(pending, original, kind, answer) | bad_reply)), "invalid_params")
    assert _proof(lab, original) == proof
    assert db_read(lab, "SELECT count(*) FROM codex_action WHERE kind='reply' AND operation_id=?",
                   (original["operation_id"],)) == [(0,)]
    _slots(other, active=0, waiting=1, open_count=1)
    running = accepted(other.dispatch("codex", key="other"), "codex")
    lab.peers.wait_gate("codex", "other-executing", connection=2)

    denied = other.dispatch("codex", key="full")
    refused(denied, "capacity_reached")
    assert denied["blocked_by"] == ["open", "global_execution", "provider_execution"]
    assert denied["limit_scope"] == "open" and denied["policy_revision"] == revision
    assert (denied["limit"], denied["active"], denied["global"]["waiting"]) == (2, 2, 1)
    assert {item["task_id"] for item in denied["occupants"]} == {original["task_id"], running["task_id"]}
    assert mcp.call("list_delegates", requested_name="codex")["requested"]["capacity"]["blocked_by"] == denied["blocked_by"]

    response = mcp.call("respond", **reply_args(pending, original, kind, answer))
    assert response["delivery"]["write_status"] == "written"
    lab.peers.wait_gate("codex", "response-written")
    assert _proof(lab, original) == (None, None, None, None, "respond")
    view = _slots(other, active=2, waiting=0, open_count=2)
    assert view["over_limit"] and view["excess"] == {"global_execution": 1}
    assert view["providers"]["codex"]["over_limit"]

    # Give the open layer room while continuing to block on recovered execution.
    _policy(lab, max_open=3, global_active=1, pools=(("codex", 1, 0),))
    denied = other.dispatch("codex", key="full")
    refused(denied, "capacity_reached")
    assert denied["limit_scope"] == "global_execution" and denied["active"] == 2
    lab.peers.release("codex", "response-written")
    codex_head(mcp, original, lambda value: value["prompt_terminal"])
    assert _slots(other, active=1, waiting=0, open_count=1)["over_limit"] is False
    lab.peers.release("codex", "other-executing", connection=2)
    codex_head(other, running, lambda value: value["prompt_terminal"])
    assert _slots(other, active=0, waiting=0, open_count=0)["providers"]["codex"]["eligible_now"]


@pytest.mark.parametrize("kind", ["question", "permission"])
def test_kimi_waiting_discounts_once_and_disabling_restores_legacy_count(lab, pipes, kind):
    _policy(lab, global_active=1, pools=(("kimi", 1, 0),))
    startup, session = prefix(lab, "kimi")
    if kind == "question":
        requests = [callback(identity, "elicitation/create", session, mode="form", message="Choose",
                             requestedSchema={"type": "object", "properties": {}}) for identity in (0, 1)]
        replies = [reply(identity, action="accept", content={}) for identity in (0, 1)]
        args = {"content": {}}
    else:
        requests = permission(session, {"command": "printf fixture"})
        replies = [selected(0, "reject")]
        args = {"option_id": "reject"}
    lab.peers.plan("kimi", [
        *startup, *requests, {"gate": "waiting"}, *replies, {"gate": "replies-written"},
        *terminal_steps(session, "done"),
    ])
    owner = connect(lab, env=pipes)
    observer = connect(lab, env=pipes)
    ticket = accepted(owner.dispatch("kimi"), "kimi")
    lab.peers.wait_gate("kimi", "waiting")
    view = _slots(observer, active=0, waiting=1, open_count=1)
    assert view["providers"]["kimi"]["waiting"] == 1 and view["providers"]["kimi"]["eligible_now"]
    assert _proof(lab, ticket)[3] == kind

    frozen = lab.cli("ps", "--state-dir", lab.root, "--json", "--provider", "kimi")
    assert frozen.returncode == 0, frozen.stderr
    report = json.loads(frozen.stdout)
    assert report["slots"]["waiting"] == 1
    assert [(task["slot_state"], task["caller_granularity"]) for task in report["tasks"]] == [
        ("interaction_wait", "connection"),
    ]
    render = lab.cli("ps", "--state-dir", lab.root)
    assert render.returncode == 0 and "interaction_wait" in render.stdout and "1 waiting" in render.stdout

    _policy(lab, max_open=None, global_active=1)
    legacy = observer.call("info")
    assert {key: legacy["concurrency"][key] for key in ("limit", "active", "uncertain", "available")} == {
        "limit": 1, "active": 1, "uncertain": 0, "available": 0,
    }
    assert not {"open", "waiting", "providers"} & legacy["concurrency"].keys()
    assert "concurrency" not in observer.call("info", section="policy", view="summary")
    rejected = observer.dispatch("dsh", key="legacy-blocks")
    refused(rejected, "capacity_reached")
    assert "limit_scope" not in rejected and rejected["active"] == 1
    before = owner.call("status", task_id=ticket["task_id"])
    assert len(before["pending_requests"]) == len(replies)
    _policy(lab, max_open=2, global_active=1, pools=(("kimi", 1, 0),))
    plan_acp(lab, "dsh", "fill global slots", gates=("running",))
    running = accepted(observer.dispatch("dsh", instruction="fill global slots"), "dsh")
    lab.peers.wait_gate("dsh", "running")
    assert _slots(observer, active=1, waiting=1, open_count=2)["available"] == 0
    lab.peers.release("kimi", "waiting")
    for request in before["pending_requests"]:
        answered = owner.call("respond", task_id=ticket["task_id"], request_id=request["request_id"], **args)
        assert answered["delivery"]["write_status"] == "written"
    lab.peers.wait_gate("kimi", "replies-written")
    assert _slots(observer, active=2, waiting=0, open_count=2)["over_limit"]
    lab.peers.release("kimi", "replies-written")
    lab.peers.release("dsh", "running")
    settled(observer, running["task_id"])
    settled(owner, ticket["task_id"])
    assert _proof(lab, ticket)[4] == "respond"


@pytest.mark.parametrize("mode", ["native", "auto-approve", "skip"])
def test_agy_only_manual_permission_releases_its_execution_slot(lab, enable_agy, pipes, mode):
    _policy(lab, pools=(("agy", 1, 0),), extra=f'[permissions.agy]\nallowed=["{mode}"]\ndefault="{mode}"')
    frames = _recorded("agy-permission")
    [prompt] = [event["message"] for event in frames if event["message"].get("method") == "session/prompt"]
    session = prompt["params"]["sessionId"]
    steps = _start(lab, session)
    if mode == "skip":
        steps = steps[:-2]
    elif mode == "auto-approve":
        steps[-2]["recv"]["params"]["value"] = "accept-edits"
        steps[-1]["send"]["result"] = json.loads(json.dumps(steps[-1]["send"]["result"]))
        for option in steps[-1]["send"]["result"]["configOptions"]:
            if option["id"] == "mode":
                option["currentValue"] = "accept-edits"
    steps.append({"recv": {"method": "session/prompt"}, "capture_id": "prompt"})
    for event in frames[1:]:
        message = event["message"]
        if event["direction"] == "client_to_provider":
            if mode == "skip":
                message = {**message, "result": {"outcome": {"outcome": "selected", "optionId": "deny"}}}
            steps.append({"recv": message, "exact": True})
            if mode != "native":
                steps.append({"gate": "automatic-answered"})
        elif message.get("id") == prompt["id"]:
            steps.append({"send": {"result": message["result"]}, "reply_to": "prompt"})
        else:
            steps.append({"send": message})
    lab.peers.plan("agy", steps)
    mcp = connect(lab, "--agy-binary", BINARIES["agy"], env=pipes)
    ticket = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")
    if mode == "native":
        view = _slots(mcp, active=0, waiting=1, open_count=1)
        assert view["providers"]["agy"]["waiting"] == 1
        [pending] = mcp.call("status", task_id=ticket["task_id"])["pending_requests"]
        answered = mcp.call("respond", task_id=ticket["task_id"], request_id=pending["request_id"], option_id="allow",
                            review_sha256=pending["permission_review"]["review_sha256"])
        assert answered["delivery"]["write_status"] == "written"
    else:
        lab.peers.wait_gate("agy", "automatic-answered")
        _slots(mcp, active=1, waiting=0, open_count=1)
        assert _proof(lab, ticket) == (None, None, None, None, None)
        lab.peers.release("agy", "automatic-answered")
    settled(mcp, ticket["task_id"])


@pytest.mark.parametrize("fault", ["FIXTURE_REVIEW_RETRY", "FIXTURE_FIRST_CHECK_UNREADY"])
def test_acp_permission_retains_the_callback_until_pause_can_be_proved(lab, pipes, fault):
    _policy(lab, pools=(("kimi", 1, 0),))
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [
        *startup, *permission(session, {"command": "printf fixture"}),
        {"gate": "before-denial"}, selected(0, "reject"), *terminal_steps(session, "done"),
    ])
    mcp = connect(lab, env=pipes | {fault: "1"})
    task = accepted(mcp.dispatch("kimi"), "kimi")
    _slots(mcp, active=0, waiting=1, open_count=1)
    [pending] = mcp.call("status", task_id=task["task_id"])["pending_requests"]
    assert _proof(lab, task)[1:4] == (pending["request_id"], pending["generation"], "permission")
    if fault == "FIXTURE_REVIEW_RETRY":
        assert pending["permission_review"]["reason"] == "permission_source_unavailable"
        assert db_read(lab, "SELECT json_extract(review_json,'$.source_write_pending') FROM interaction"
                            " WHERE request_id=?", (pending["request_id"],)) == [(1,)]
    lab.peers.release("kimi", "before-denial")
    response = mcp.call("respond", task_id=task["task_id"], request_id=pending["request_id"], option_id="reject")
    assert response["delivery"]["write_status"] == "written"
    settled(mcp, task["task_id"])


def test_session_identity_degrading_to_same_connection_cannot_claim_first_burst(lab, pipes):
    _policy(lab, pools=(("kimi", 1, 1),))
    plan_acp(lab, "kimi", "first", gates=("first-running",))
    mcp = connect(lab, family="codex", env=pipes)
    task = accepted(mcp.call("dispatch", **dispatch_args(lab, "kimi", "first", "first"),
                             meta={"threadId": str(uuid4())}), "kimi")
    lab.peers.wait_gate("kimi", "first-running")
    assert _view(mcp)["providers"]["kimi"]["caller_active"] == 1
    refusal = mcp.call("dispatch", **dispatch_args(lab, "kimi", "repeat", "repeat"))
    refused(refusal, "capacity_reached")
    assert refusal["reason"] == "caller_already_active"
    assert refusal["pool"]["caller_granularity"] == "connection" and refusal["pool"]["caller_active"] == 1
    assert db_read(lab, "SELECT count(*) FROM operation") == [(1,)]
    lab.peers.release("kimi", "first-running")
    settled(mcp, task["task_id"])


def test_codex_six_regular_and_three_first_orders_keep_other_pools_available(lab, pipes):
    _policy(lab, pools=(("codex", 6, 3), ("kimi", 1, 0), ("dsh", 1, 0)))

    def agy_caller(session):
        return lab.serve("--codex-binary", BINARIES["codex"], "--codex-home", lab.env["CODEX_HOME"],
                         client_name="antigravity-client", env={**pipes, "ANTIGRAVITY_CONVERSATION_ID": session})

    def begin(client, slot, name):
        thread, turn = str(uuid4()), str(uuid4())
        lab.peers.plan("codex", [
            *opening(lab, thread_id=thread), *turn_steps(thread_id=thread, turn_id=turn), {"gate": "running"},
            *final_turn(lab, thread_id=thread, turn_id=turn),
        ], connection=slot)
        task = accepted(client.dispatch("codex", key=name), "codex")
        lab.peers.wait_gate("codex", "running", connection=slot)
        return task

    a = agy_caller("session-a")
    holders = [(a, begin(a, number, f"a{number}")) for number in range(1, 7)]
    a7 = a.dispatch("codex", key="a7")
    refused(a7, "capacity_reached")
    assert a7["reason"] == "caller_already_active" and a7["limit_scope"] == "provider_execution"
    reconnected = agy_caller("session-a")
    assert reconnected.call("list_delegates")["concurrency"]["providers"]["codex"]["caller_active"] == 6
    for number, name in enumerate(("session-b", "session-c", "session-d"), start=7):
        caller = agy_caller(name)
        capacity = caller.call("info", section="agents", provider="codex", refresh=False)["route_facts"]["codex"]["capacity"]
        assert capacity["caller_granularity"] == "session" and capacity["eligible_now"]
        holders.append((caller, begin(caller, number, name)))
        if number == 7:
            denied = caller.dispatch("codex", key="second")
            refused(denied, "capacity_reached")
            assert denied["reason"] == "caller_already_active"

    for provider in ("kimi", "dsh"):
        plan_acp(lab, provider, "independent", gates=("running",))
        item = accepted(a.dispatch(provider, key=provider, instruction="independent"), provider)
        lab.peers.wait_gate(provider, "running")
        holders.append((a, item))
    full = _slots(a, active=11, waiting=0, open_count=11)
    assert full["providers"]["codex"]["active"] == 9
    assert full["providers"]["kimi"]["active"] == full["providers"]["dsh"]["active"] == 1
    assert db_read(lab, "SELECT count(*) FROM v026_operation_scheduling") == [(11,)]
    assert db_read(lab, "SELECT count(DISTINCT caller_key) FROM v026_operation_scheduling") == [(4,)]

    for number in range(1, 10):
        lab.peers.release("codex", "running", connection=number)
    for provider in ("kimi", "dsh"):
        lab.peers.release(provider, "running")
    for owner, task in holders:
        settled(owner, task["task_id"], stop="completed" if task["provider"] == "codex" else "end_turn")


def test_followup_uses_its_own_caller_thread_and_replay_preserves_ownership(lab, pipes):
    _policy(lab, pools=(("kimi", 1, 1),))
    mcp = connect(lab, family="codex", env=pipes)
    session = plan_acp(lab, "kimi", "initial")
    first_meta, second_meta = ({"threadId": str(uuid4())} for _ in range(2))
    initial = accepted(mcp.call("dispatch", **dispatch_args(lab, "kimi", "first", "initial"), meta=first_meta), "kimi")
    settled(mcp, initial["task_id"])
    retired(lab, mcp, initial["task_id"])
    plan_acp(lab, "kimi", "continuation", session=session, resume=True, gates=("resumed",), connection=2)
    args = {"task_id": initial["task_id"], "request_key": "continuation", "instruction": "continuation"}
    sequel = accepted(mcp.call("followup", **args, meta=second_meta), "kimi")
    lab.peers.wait_gate("kimi", "resumed", connection=2)
    result = mcp.call("followup", **args, meta=first_meta)
    assert result["replayed"] and result["operation_id"] == sequel["operation_id"]
    counts = []
    for metadata in (first_meta, second_meta):
        pool = mcp.call("list_delegates", meta=metadata)["concurrency"]["providers"]["kimi"]
        assert pool["caller_granularity"] == "session"
        counts.append((pool["caller_active"], pool["eligible_now"]))
    assert counts == [(0, True), (1, False)]
    origin, continuation = db_read(lab, """
        SELECT caller_key,caller_granularity FROM v026_operation_scheduling ORDER BY rowid
    """)
    assert origin[0] != continuation[0] and origin[1] == continuation[1] == "session"
    assert all(metadata["threadId"] not in json.dumps([origin, continuation]) for metadata in (first_meta, second_meta))
    lab.peers.release("kimi", "resumed", connection=2)
    settled(mcp, initial["task_id"])


def test_two_mcp_writers_recheck_the_same_session_burst_before_admitting(lab, pipes):
    _policy(lab, pools=(("kimi", 1, 2),))
    gate = lab.directory / "commit-race"
    gate.mkdir()
    with (Path(pipes["PYTHONPATH"]) / "sitecustomize.py").open("a", encoding="utf-8") as module:
        module.write(f"""
from pathlib import Path
from time import monotonic, sleep
from chancery.tasks import TaskService

before = TaskService._check_program
gate = Path({str(gate)!r})

def pause_preflight(self, provider, workspace, audit):
    before(self, provider, workspace, audit)
    if audit.rpc_id in ("contender-a", "contender-b"):
        (gate / audit.rpc_id).touch()
        deadline = monotonic() + 4
        while not (gate / "start").exists():
            assert monotonic() < deadline
            sleep(.01)

TaskService._check_program = pause_preflight
""")
    a = connect(lab, family="codex", env=pipes)
    b = connect(lab, "--route-id", "contender", family="codex", env=pipes)
    plan_acp(lab, "kimi", "regular", gates=("regular-running",))
    plan_acp(lab, "kimi", "burst", gates=("burst-running",), connection=2)
    original = accepted(a.call("dispatch", **dispatch_args(lab, "kimi", "regular", "regular"),
                               meta={"threadId": str(uuid4())}), "kimi")
    lab.peers.wait_gate("kimi", "regular-running")
    same_session = {"threadId": str(uuid4())}
    pending = [client.begin_call("dispatch", **dispatch_args(lab, "kimi", rpc, "burst"),
                                 meta=same_session, rpc_id=rpc)
               for client, rpc in ((a, "contender-a"), (b, "contender-b"))]
    try:
        eventually(lambda: all((gate / rpc).exists() for rpc in pending), bool, timeout=4)
    finally:
        (gate / "start").touch()
    responses = [client.receive_call(rpc) for client, rpc in zip((a, b), pending, strict=True)]
    [rejected] = [item for item in responses if "code" in item]
    refused(rejected, "capacity_reached")
    assert rejected["reason"] == "caller_already_active"
    [winner] = [item for item in responses if item is not rejected]
    accepted(winner, "kimi")
    lab.peers.wait_gate("kimi", "burst-running", connection=2)
    winner_client = (a, b)[responses.index(winner)]
    assert _slots(a, active=2, waiting=0, open_count=2)["providers"]["kimi"]["burst_available"] == 1
    assert db_read(lab, "SELECT count(*) FROM operation") == [(2,)]
    assert len(list((lab.root / "locks").glob("task-*.lock"))) == 2
    refused_audit = eventually(lambda: db_read(lab, """
        SELECT task_id, operation_id, json_extract(output_json,'$.admitted') FROM call_audit
        WHERE invocation_id=? AND published_seq IS NOT NULL
    """, (rejected["invocation_id"],)), bool)
    assert refused_audit == [(None, None, None)]
    lab.peers.release("kimi", "regular-running")
    lab.peers.release("kimi", "burst-running", connection=2)
    settled(a, original["task_id"])
    settled(winner_client, winner["task_id"])


@pytest.mark.parametrize("variant", ["nonblocking", "diagnostic", "independent-tool"])
def test_codex_retains_execution_when_native_evidence_does_not_prove_a_block(lab, pipes, variant):
    _policy(lab, pools=(("codex", 1, 0),))
    if variant == "diagnostic":
        wire = unsupported_request(lab, "url") | {"id": 0}
        steps = [{"send": wire}, {"recv": {"id": 0, "error": {"code": -32601}}}]
    else:
        steps, _ = callbacks(lab, "nonblocking" if variant == "nonblocking" else "question")
        if variant == "independent-tool":
            steps.insert(0, callback_step("command-item-started", workspace=lab.workspace))
    lab.peers.plan("codex", [*_codex_waiting_turn(lab), *steps, {"gate": "projected"}, *final_turn(lab)])
    mcp = connect(lab, codex=True, env=pipes)
    task = accepted(mcp.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "projected")
    head = codex_head(mcp, task, lambda view: bool(view.get("pending_requests") or view.get("diagnostic")))
    if variant == "diagnostic":
        assert head["diagnostic"]["code"] == "unsupported_native_callback"
    else:
        [row] = head["pending_requests"]
        assert row["blocking"] is (variant == "independent-tool")
    _slots(mcp, active=1, waiting=0, open_count=1)
    assert _proof(lab, task) == (None, None, None, None, None)
    lab.peers.release("codex", "projected")
    settled(mcp, task["task_id"], stop="completed")


def test_codex_withdrawal_invalidates_a_persisted_pause(lab, pipes):
    _policy(lab, pools=(("codex", 1, 0),))
    requests, _ = callbacks(lab, "question")
    lab.peers.plan("codex", [
        *_codex_waiting_turn(lab), *requests, {"gate": "before-withdrawal"}, resolved_step(0),
        {"gate": "withdrawn"}, *final_turn(lab),
    ])
    mcp = connect(lab, codex=True, env=pipes)
    task = accepted(mcp.dispatch("codex"), "codex")
    _slots(mcp, active=0, waiting=1, open_count=1)
    lab.peers.release("codex", "before-withdrawal")
    lab.peers.wait_gate("codex", "withdrawn")
    _slots(mcp, active=1, waiting=0, open_count=1)
    assert _proof(lab, task) == (None, None, None, None, "native_progress")
    lab.peers.release("codex", "withdrawn")
    settled(mcp, task["task_id"], stop="completed")


def test_codex_reply_to_first_of_two_callbacks_does_not_republish_the_second(lab, pipes):
    _policy(lab, pools=(("codex", 1, 0),))
    first, answer = callbacks(lab, "question", rpc_id=0)
    second, _ = callbacks(lab, "question", rpc_id=1)
    third, _ = callbacks(lab, "question", rpc_id=2)
    lab.peers.plan("codex", [
        *_codex_waiting_turn(lab), *first, *second,
        {"recv": {"id": 0, "result": answer}, "exact": True}, {"gate": "first-answered"},
        *third, {"gate": "reply-unresolved"}, resolved_step(0), *final_turn(lab),
    ])
    mcp = connect(lab, codex=True, env=pipes)
    task = accepted(mcp.dispatch("codex"), "codex")
    head = codex_head(mcp, task, lambda view: len(view.get("pending_requests", ())) == 2)
    first_request, second_request = head["pending_requests"]
    _slots(mcp, active=0, waiting=1, open_count=1)
    assert _proof(lab, task)[1] == second_request["request_id"]
    response = mcp.call("respond", **reply_args(first_request, task, "question", answer))
    assert response["delivery"]["write_status"] == "written"
    lab.peers.wait_gate("codex", "first-answered")
    assert _proof(lab, task) == (None, None, None, None, "respond")
    _slots(mcp, active=1, waiting=0, open_count=1)
    lab.peers.release("codex", "first-answered")
    pending_callback(mcp, task, first[-1]["send"]["method"],
                     excluding=(first_request["request_id"], second_request["request_id"]))
    assert _proof(lab, task) == (None, None, None, None, "respond")
    _slots(mcp, active=1, waiting=0, open_count=1)
    lab.peers.release("codex", "reply-unresolved")
    settled(mcp, task["task_id"], stop="completed")


@pytest.mark.parametrize("method,status,thread,preserves_pause", [
    ("model/rerouted", None, THREAD_ID, False),
    ("fixture/unknownStreaming", None, THREAD_ID, False),
    ("thread/tokenUsage/updated", None, THREAD_ID, True),
    ("account/rateLimits/updated", None, THREAD_ID, True),
    ("hook/completed", None, THREAD_ID, True),
    ("thread/name/updated", None, THREAD_ID, True),
    pytest.param("thread/status/changed", {"type": "active", "activeFlags": ["waitingOnApproval"]}, THREAD_ID,
                 True, id="approval-status"),
    pytest.param("thread/status/changed", {"type": "active", "activeFlags": ["waitingOnUserInput"]}, THREAD_ID,
                 True, id="user-input-status"),
    pytest.param("thread/status/changed", {"type": "active", "activeFlags": []}, THREAD_ID,
                 False, id="active-without-wait"),
    pytest.param("thread/status/changed", {"type": "idle"}, THREAD_ID, False, id="idle"),
    pytest.param("thread/status/changed", {"type": "active", "activeFlags": ["waitingOnApproval"]},
                 "00000000-0000-7000-8000-000000000099", False, id="other-thread-waiting"),
])
def test_codex_only_metadata_and_waiting_status_republish_a_blocking_approval(lab, pipes, method, status, thread,
                                                                          preserves_pause):
    _policy(lab, pools=(("codex", 1, 0),))
    requests, _ = callbacks(lab, "command")
    if method == "model/rerouted":
        progress = model_rerouted(from_model="original", to_model="alternate")
    elif method == "thread/tokenUsage/updated":
        progress = {"send": frame("usage-second", turn_id=TURN_ID)}
    elif method == "account/rateLimits/updated":
        progress = {"send": {"method": method, "params": {"rateLimits": {"primary": None, "secondary": None}}}}
    else:
        params = {"threadId": thread, "status": status} if status else {"threadId": thread, "turnId": TURN_ID}
        progress = {"send": {"method": method, "params": params}}
    lab.peers.plan("codex", [
        *_codex_waiting_turn(lab), *requests, {"gate": "before-progress"}, progress,
        {"gate": "after-progress"}, *final_turn(lab),
    ])
    done = lab.directory / "stream-checked"
    mcp = connect(lab, codex=True, env=pipes | {"FIXTURE_STREAM_WITNESS": str(done), "FIXTURE_STREAM_METHOD": method})
    task = accepted(mcp.dispatch("codex"), "codex")
    _slots(mcp, active=0, waiting=1, open_count=1)
    original = _proof(lab, task)
    lab.peers.wait_gate("codex", "before-progress")
    done.with_suffix(".armed").touch()
    lab.peers.release("codex", "before-progress")
    eventually(done.exists, bool)
    if preserves_pause:
        _slots(mcp, active=0, waiting=1, open_count=1)
        assert _proof(lab, task) == (*original[:4], "native_progress")
    else:
        assert _proof(lab, task) == (None, None, None, None, "native_progress")
        _slots(mcp, active=1, waiting=0, open_count=1)
    report = lab.cli("ps", "--state-dir", lab.root, "--json", "--provider", "codex")
    assert report.returncode == 0, report.stderr
    [running] = json.loads(report.stdout)["tasks"]
    assert running["slot_state"] == ("interaction_wait" if preserves_pause else "executing")
    assert len(mcp.call("status", task_id=task["task_id"])["pending_requests"]) == 1
    lab.peers.release("codex", "after-progress")
    settled(mcp, task["task_id"], stop="completed")


def test_written_codex_steer_keeps_execution_while_its_outcome_is_unknown(lab, pipes):
    _policy(lab, pools=(("codex", 1, 0),))
    original, _ = callbacks(lab, "question", rpc_id=0)
    fresh, _ = callbacks(lab, "question", rpc_id=1)
    instruction = "Update the original turn"
    write, gate, response = steer_steps(instruction, before_reply="steer-in-flight")
    lab.peers.plan("codex", [
        *_codex_waiting_turn(lab), *original, write, *fresh, gate, response, *final_turn(lab),
    ])
    mcp = connect(lab, codex=True, env=pipes | {"FIXTURE_SHORT_STEER": "1"})
    task = accepted(mcp.dispatch("codex"), "codex")
    _slots(mcp, active=0, waiting=1, open_count=1)
    steer = mcp.call("steer", task_id=task["task_id"], instruction=instruction, request_key="steer")
    assert steer["state"] == "send_unknown", steer
    lab.peers.wait_gate("codex", "steer-in-flight")
    codex_head(mcp, task, lambda view: len(view.get("pending_requests", ())) == 2)
    assert _proof(lab, task) == (None, None, None, None, "steer")
    _slots(mcp, active=1, waiting=0, open_count=1)
    lab.peers.release("codex", "steer-in-flight")
    settled(mcp, task["task_id"], stop="completed")


@pytest.mark.parametrize("provider", ["kimi", "codex"])
def test_shutdown_drains_a_paused_reader_while_sqlite_is_write_locked(lab, pipes, provider):
    _policy(lab, pools=((provider, 1, 0),))
    if provider == "codex":
        requests, _ = callbacks(lab, "question")
        opening_steps = [*_codex_waiting_turn(lab), *requests]
        terminal = {"send": {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}}
    else:
        startup, session = prefix(lab, "kimi")
        opening_steps = [*startup, callback(0, "elicitation/create", session, mode="form", message="Choose",
                                           requestedSchema={"type": "object", "properties": {}})]
        terminal = native_result("first-prompt", stopReason="end_turn")
    lab.peers.plan(provider, [*opening_steps, {"gate": "before-terminal"}, terminal, {"gate": "terminal-sent"}])
    witness = lab.directory / "drain"
    witness.mkdir()
    mcp = connect(lab, codex=provider == "codex", env=pipes | {"FIXTURE_DRAIN_WITNESS": str(witness)})
    task = accepted(mcp.dispatch(provider), provider)
    _slots(mcp, active=0, waiting=1, open_count=1)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3", isolation_level=None)) as blocker:
        blocker.execute("BEGIN IMMEDIATE")
        try:
            lab.peers.release(provider, "before-terminal")
            eventually((witness / "paused-read").exists, bool)
            assert not (witness / "terminal-read").exists()
            mcp.send_eof()
            # Prove the terminal enters the transport queue before we let
            # the scheduling clear acquire the writer.
            eventually((witness / "terminal-read").exists, bool, timeout=2)
        finally:
            blocker.rollback()
    lab.peers.release(provider, "terminal-sent")
    assert mcp.close() == 0
    if provider == "codex":
        [saved] = codex_evidence_rows(
            lab, "task_id=? AND kind='native_record' AND json_extract(payload,'$.method')='turn/completed'",
            (task["task_id"],),
        )
        assert json.loads(saved["payload"])["frame"] == terminal["send"]
    else:
        assert db_read(lab, "SELECT terminal_kind FROM turn WHERE operation_id=?",
                       (task["operation_id"],)) == [("native_stop",)]


@pytest.mark.parametrize("change", ["partial-input", "owner-killed"])
def test_claim_or_receive_frontier_loss_counts_the_original_as_executing(lab, pipes, change):
    _policy(lab, pools=(("kimi", 1, 0),))
    startup, session = prefix(lab, "kimi")
    form = callback(0, "elicitation/create", session, mode="form", message="Choose",
                    requestedSchema={"type": "object", "properties": {}})
    steps = [*startup, form, {"gate": "await-user"}]
    if change == "partial-input":
        progress = chunk("kimi", session, "activity")
        wire = json.dumps(progress["send"]) + "\n"
        cut = len(wire) // 2
        steps += [{"raw": wire[:cut]}, {"gate": "incomplete"}, {"raw": wire[cut:]}]
    lab.peers.plan("kimi", [*steps, *terminal_steps(session, "done")])
    owner = connect(lab, env=pipes)
    observer = connect(lab, env=pipes)
    task = accepted(owner.dispatch("kimi"), "kimi")
    _slots(observer, active=0, waiting=1, open_count=1)
    if change == "owner-killed":
        owner.process.kill()
        owner.process.wait(timeout=5)
        assert _proof(lab, task)[3] == "question"
    else:
        lab.peers.release("kimi", "await-user")
        lab.peers.wait_gate("kimi", "incomplete")
        eventually(lambda: _proof(lab, task), lambda proof: proof == (None, None, None, None, "native_progress"))
    _slots(observer, active=1, waiting=0, open_count=1)
    refusal = observer.dispatch("kimi", key="slots-still-held")
    refused(refusal, "capacity_reached")
    assert refusal["limit_scope"] == "provider_execution" and refusal["active"] == 1
    if change == "partial-input":
        lab.peers.release("kimi", "incomplete")
        settled(owner, task["task_id"])


def test_acp_writer_can_recheck_a_still_blocked_request_after_telemetry(lab, pipes):
    _policy(lab, pools=(("kimi", 1, 0),))
    startup, session = prefix(lab, "kimi")
    form = callback(0, "elicitation/create", session, mode="form", message="Choose",
                    requestedSchema={"type": "object", "properties": {}})
    lab.peers.plan("kimi", [
        *startup, form, {"gate": "before-telemetry"}, update(session, "usage_update", used=1, size=10),
        {"gate": "still-waiting"}, reply(0, action="accept", content={}), *terminal_steps(session, "done"),
    ])
    mcp = connect(lab, env=pipes)
    task = accepted(mcp.dispatch("kimi"), "kimi")
    _slots(mcp, active=0, waiting=1, open_count=1)
    original = _proof(lab, task)
    lab.peers.release("kimi", "before-telemetry")
    lab.peers.wait_gate("kimi", "still-waiting")
    repaired = eventually(lambda: _proof(lab, task), lambda proof: proof[4] == "native_progress" and bool(proof[0]))
    assert repaired[:4] == original[:4]
    _slots(mcp, active=0, waiting=1, open_count=1)
    lab.peers.release("kimi", "still-waiting")
    response = mcp.call("respond", task_id=task["task_id"], request_id=original[1], content={})
    assert response["delivery"]["write_status"] == "written"
    settled(mcp, task["task_id"])


def test_dsh_automatic_permission_stays_in_execution(lab, pipes):
    _policy(lab, pools=(("dsh", 1, 0),))
    startup, session = prefix(lab, "dsh")
    asks = permission(session, {"command": "printf fixture"})
    lab.peers.plan("dsh", [
        *startup, *asks, selected(0, "approve_once"), {"gate": "automatic-answer"}, *terminal_steps(session, "done"),
    ])
    mcp = connect(lab, env=pipes)
    task = accepted(mcp.dispatch("dsh"), "dsh")
    lab.peers.wait_gate("dsh", "automatic-answer")
    _slots(mcp, active=1, waiting=0, open_count=1)
    assert _proof(lab, task) == (None, None, None, None, None)
    lab.peers.release("dsh", "automatic-answer")
    settled(mcp, task["task_id"])


@pytest.mark.parametrize("action", ["cancel", "close", "eof"])
def test_acp_control_or_eof_invalidates_a_live_pause(lab, pipes, action):
    _policy(lab, max_open=1, pools=(("kimi", 1, 0),))
    startup, session = prefix(lab, "kimi")
    steps = [*startup, callback(0, "elicitation/create", session, mode="form", message="Choose",
                               requestedSchema={"type": "object", "properties": {}}), {"gate": "waiting"}]
    if action == "eof":
        steps.append({"exit": 0})
    else:
        steps += [native_recv(f"session/{action}", {"sessionId": session}, capture_id=action if action == "close" else None),
                  {"gate": "control"},
                  native_result("first-prompt", stopReason="cancelled")]
        if action == "close":
            steps.append(native_result("close"))
    lab.peers.plan("kimi", steps)
    mcp = connect(lab, env=pipes)
    task = accepted(mcp.dispatch("kimi"), "kimi")
    _slots(mcp, active=0, waiting=1, open_count=1)
    lab.peers.release("kimi", "waiting")
    if action == "eof":
        eventually(lambda: _proof(lab, task), lambda proof: proof == (None, None, None, None, "eof"))
    else:
        response = mcp.call(action, task_id=task["task_id"])
        assert "code" not in response, response
        lab.peers.wait_gate("kimi", "control")
        assert _proof(lab, task) == (None, None, None, None, action)
        _slots(mcp, active=1, waiting=0, open_count=1)
        lab.peers.release("kimi", "control")
        settled(mcp, task["task_id"], stop="cancelled")


def test_new_capacity_refusal_preserves_scope_under_the_final_frame_ceiling(lab, pipes):
    mcp = connect(lab, family="codex", env=pipes)
    _fill_capacity(lab, 200)
    revision = _policy(lab, max_open=220, pools=(("kimi", 200, 0),))
    rpc_id = "字\\\"" * 1200
    mcp.capture_wire(rpc_id)
    rpc = mcp.begin_call("dispatch", **dispatch_args(lab, "kimi", "bounded"), rpc_id=rpc_id)
    body = mcp.receive_call(rpc)
    refused(body, "capacity_reached")
    assert body["limit_scope"] == "provider_execution" and body["policy_revision"] == revision
    assert (body["limit"], body["active"], body["uncertain"], body["available"]) == (200, 200, 1, 0)
    assert body["occupants_truncated"] and len(mcp.raw_frame(rpc)) <= CODEX_CEILING_BYTES
    assert "synthetic-label" not in json.dumps(body)
    assert [row["task_id"] for row in body["occupants"]] == [
        item["task_id"] for item in body["read"]["arguments"]["tasks"]
    ]
