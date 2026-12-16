"""Mode B Codex transport, wire compatibility and configuration regressions."""

import json
import os
from pathlib import Path
import signal
from uuid import uuid4

import pytest

from chancery.agents.catalog import RouteEffectiveness
from chancery.agents.routes import Route
from chancery.api import modeb_info
from chancery.common import ToolError
from chancery.feedback.review import review
from chancery.native import encode, process
from chancery.native.codex.wire_shape import protected_payload_issue
from chancery.native.modeb import CODEX_RECEIVE_BYTES
from peers import codex_frames as wire
from test_modeb_provider import _open_codex, _task, await_status, result_pages, service, state


@pytest.fixture
def lab(default_lab):
    return default_lab


def _delta(size):
    return {"method": "item/agentMessage/delta", "params": {
        "threadId": wire.THREAD_ID, "turnId": wire.TURN_ID, "itemId": "output", "delta": "x" * size,
    }}


def _diagnostics(service, head):
    text, _ = result_pages(service, head["task_id"], head["turn_id"], section="diagnostics")
    return json.loads(text)


def _turn_reply(lab, opening, *, connection=1, thread_id=wire.THREAD_ID, turn_id=wire.TURN_ID,
                before_started=(), before_terminal=()):
    steps = wire.completed_steps(text="fixture answer", thread_id=thread_id, turn_id=turn_id)
    item = steps[-1]["send"]["params"]["turn"]["items"][0]
    turn = wire.turn_steps(thread_id=thread_id, turn_id=turn_id)
    lab.peers.plan("codex", [
        *opening, *turn[:2], *before_started, *turn[2:],
        *wire.history_steps(lab.workspace, thread_id=thread_id, items={turn_id: [[item]]}),
        *before_terminal, *steps, {"gate": "idle"},
    ], connection=connection)


def test_modeb_codex_accepts_frames_above_one_mib_and_keeps_native_interrupt(service, lab):
    frame = _delta(2 * 1024 * 1024)
    size = len(encode(frame))
    assert 1_048_576 < size < CODEX_RECEIVE_BYTES == 8_388_608
    terminal = {"method": "turn/completed", "params": {
        "threadId": wire.THREAD_ID, "turn": wire.terminal_turn(status="interrupted"),
    }}
    lab.peers.plan("codex", [
        *_open_codex(lab), *wire.turn_steps(),
        *wire.history_steps(lab.workspace, items={wire.TURN_ID: [[]]}),
        {"send": frame}, {"gate": "large-frame-sent"},
        {"recv": {"method": "turn/interrupt", "params": {"turnId": wire.TURN_ID}}, "capture_id": "interrupt"},
        {"send": {"result": {}}, "reply_to": "interrupt"},
        {"send": terminal}, {"gate": "idle"},
    ])
    task = _task(service, lab, "codex")["task_id"]
    lab.peers.wait_gate("codex", "large-frame-sent")
    controller = service.controller(task)
    transport = controller.native._server.transport
    lab.peers.release("codex", "large-frame-sent")
    receipt = service.call("cancel", {"task_id": task})
    head = await_status(service, task, lambda row: row["prompt_terminal"])
    assert receipt["write_status"] == "written" and head["state"] == "cancelled"
    assert head["terminal_basis"]["event"] == "turn/completed"
    assert transport.stdout_snapshot()["peak_bytes"] == size
    assert transport.stdout_snapshot()["overflowed"] == 0
    assert transport.resource_snapshot()["process_exited"] is False


@pytest.mark.parametrize("bound", [True, False], ids=["known-turn", "lost-start-reply"])
def test_overflow_cancel_confirms_original_process_exit_and_releases_capacity(state, service, lab, bound):
    (state.root / "policy.toml").write_text(
        "schema = 1\n[delegation.concurrency]\nmax_open = 2\n"
        "[delegation.concurrency.providers.codex]\nmax_active = 1\n",
    )
    frame = _delta(CODEX_RECEIVE_BYTES)
    size = len(encode(frame))
    turn = wire.turn_steps()
    interrupted = [
        {"recv": {"method": "turn/interrupt"}, "capture_id": "interrupt"},
        {"send": {"result": {}}, "reply_to": "interrupt"},
        {"gate": "before-overflow"},
    ] if bound else []
    lab.peers.plan("codex", [
        *_open_codex(lab), *(turn if bound else turn[:1]), *interrupted, {"send": frame}, {"gate": "overflow"},
    ])
    task = _task(service, lab, "codex")["task_id"]
    if bound:
        await_status(service, task, lambda row: row["write_status"] == "written")
        first_cancel = service.call("cancel", {"task_id": task})
        assert first_cancel["delivery"]["state"] == "sent" and first_cancel["in_flight"]
        lab.peers.release("codex", "before-overflow")
    head = await_status(service, task, lambda row: row["progress"].get("reason") == "native_frame_overflow")
    overflow = head["progress"]["native_frame_overflow"]
    assert overflow["limit_bytes"] == 8_388_608 and overflow["bytes_received"] == size and overflow["complete"]
    assert head["in_flight"] and not head["prompt_terminal"]
    assert _diagnostics(service, head)["progress"]["native_frame_overflow"] == overflow
    with pytest.raises(ToolError) as full:
        _task(service, lab, "codex", "capacity")
    assert full.value.code == "capacity_reached"
    transport = service.controller(task).native._server.transport
    writer = transport._writer_group
    assert writer and writer["pid"] == transport.pid and writer["uid"] == os.geteuid()
    assert writer["birth"] and writer["pgid"] == transport.pid
    receipt = service.call("cancel", {"task_id": task})
    assert receipt["stop_confirmation"] == "process_exit" and receipt["state"] == "cancelled"
    assert receipt["prompt_terminal"] and not receipt["in_flight"]
    assert receipt["delivery"] == {"state": "confirmed", "basis": "original_native_process_exit"}
    assert receipt["observation_end_basis"] == {"reason": "native_frame_overflow", **overflow}
    assert transport.resource_snapshot()["process_exit_code"] == -signal.SIGKILL
    assert transport.original_writer_exited()
    with state.read() as db:
        capacity, native_turn = db.execute("""
            SELECT c.state,b.native_turn FROM capacity c JOIN turn b ON c.op=b.op WHERE b.turn_id=?
        """, (head["turn_id"],)).fetchone()
    assert capacity == "released" and (native_turn is not None) == bound
    assert service.call("cancel", {"task_id": task}) == {**receipt, "replayed": True}
    assert service.call("close", {"task_id": task})["in_flight"] is False
    assert _diagnostics(service, head)["progress"]["native_frame_overflow"] == overflow
    thread_id = str(uuid4())
    initialize = _open_codex(lab)[:3]
    _turn_reply(lab, [*initialize, *wire.thread_steps(lab.workspace, thread_id=thread_id)], connection=2,
                thread_id=thread_id, turn_id=str(uuid4()))
    other = _task(service, lab, "codex", "capacity")["task_id"]
    assert await_status(service, other, lambda row: row["final"])["state"] == "completed"
    assert len(lab.peers.received("codex", method="turn/interrupt")) == int(bound)


def test_eof_preserves_cancel_path_and_rejects_reused_writer_identity(service, lab, monkeypatch):
    lab.peers.plan("codex", [
        *_open_codex(lab), *wire.turn_steps(), {"close_stdout": True}, {"gate": "writer-still-running"},
    ])
    task = _task(service, lab, "codex")["task_id"]
    await_status(service, task, lambda row: row["progress"].get("reason") == "native_connection_lost")
    transport = service.controller(task).native._server.transport
    original_identity = process.local_child_group_identity
    for mismatch in ({"uid": os.geteuid() + 1}, {"birth": "another-process-birth"}):
        with monkeypatch.context() as patch:
            patch.setattr(process, "local_child_group_identity", lambda pid: original_identity(pid) | mismatch)
            signals = []
            patch.setattr(os, "killpg", lambda pgid, sig: signals.append((pgid, sig)))
            receipt = service.call("cancel", {"task_id": task})
            assert signals == []
            assert receipt["stop_confirmation"] == "unconfirmed" and receipt["in_flight"]
            assert receipt["delivery"] == {"state": "not_sent", "basis": "native_writer_identity_unverified"}
            assert transport.resource_snapshot()["process_exited"] is False
    with monkeypatch.context() as patch:
        patch.setattr(transport, "original_writer_exited", lambda: False)
        receipt = service.call("cancel", {"task_id": task})
        assert receipt["stop_confirmation"] == "unconfirmed" and receipt["in_flight"]
        assert receipt["delivery"] == {"state": "unknown", "basis": "native_process_exit_unverified"}
    receipt = service.call("cancel", {"task_id": task})
    assert receipt["stop_confirmation"] == "process_exit" and not receipt["in_flight"]
    assert transport.original_writer_exited()


def test_stop_closes_receive_queue_and_resource_read_preserves_writer_witness(service, lab, monkeypatch):
    lab.peers.plan("codex", [*_open_codex(lab), *wire.turn_steps(), {"gate": "writer-still-running"}])
    task = _task(service, lab, "codex")["task_id"]
    await_status(service, task, lambda row: row["progress"]["phase"] == "running")
    controller = service.controller(task)
    native = controller.native
    server = native._server
    transport = server.transport

    with monkeypatch.context() as patch:
        patch.setattr(transport, "_stdout_eof", True)
        patch.setattr(transport, "_stderr_eof", True)
        patch.setattr(transport._process, "poll", lambda: pytest.fail("resource_snapshot reaped the writer witness"))
        assert transport.resource_snapshot()["process_exited"] is False

    signal_writer = transport.signal_original_writer

    def signal_after_sealing():
        assert server._stopping and not controller._codex_poll_disabled
        return signal_writer()

    monkeypatch.setattr(native, "_damaged", True)
    monkeypatch.setattr(transport, "signal_original_writer", signal_after_sealing)
    receipt = service.call("cancel", {"task_id": task})
    assert receipt["stop_confirmation"] == "process_exit" and transport.original_writer_exited()


def _modern_threads(steps, version="0.174.0"):
    for step in steps:
        message = step.get("send", step.get("respond_to", {}).get("send", {}))
        payload = message.get("result", message.get("params", {}))
        if "thread" in payload:
            payload["thread"].update(cliVersion=version, daybreakProgramPropagationEnrolled=None)
    return steps


@pytest.mark.parametrize(("method", "record", "section"), [
    ("thread/start", "thread-start-result", "result"),
    ("thread/started", "thread-started", "params"),
    ("thread/resume", "thread-resume-result", "result"),
    ("thread/read", "thread-read-result", "result"),
])
@pytest.mark.parametrize("version", ["0.172.0", "0.174.0"])
def test_current_wire_accepts_documented_thread_metadata(method, record, section, version):
    message = wire.frame(record)
    _modern_threads([{"send": message}], version)
    payload = message[section]
    assert protected_payload_issue(method, payload) is None
    payload["thread"]["daybreakProgramPropagationEnrolled"] = {"private": "detail"}
    assert protected_payload_issue(method, payload) == {"reason": "schema_mismatch"}


_MISSING = object()


def _rollout(lab, *contexts, thread_id=wire.THREAD_ID):
    path = Path(lab.env["CODEX_HOME"]) / "sessions/2026/12/01" / f"rollout-2026-12-01T01-02-03-{wire.THREAD_ID}.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(encode({"type": "session_meta", "payload": {"id": thread_id}}) + b"".join(
        encode({"type": "turn_context", "payload": context}) for context in contexts
    ))
    return path


@pytest.mark.parametrize(("wire_tier", "context_tiers", "thread_tier", "expected"), [
    (None, ("priority",), "standard", "priority"),
    ("default", (), "standard", None),
    ("priority", (None,), "priority", "standard"),
    (_MISSING, ("priority", "priority"), None, "priority"),
    (_MISSING, (None,), None, "standard"),
    (_MISSING, ("default",), None, "standard"),
    (_MISSING, (_MISSING,), None, None),
    ("priority", ("priority", "flex"), "priority", None),
])
def test_effective_service_tier_is_bound_to_the_original_turn(lab, service, state, wire_tier, context_tiers,
                                                            thread_tier, expected):
    contexts = [{"turn_id": wire.TURN_ID, **({"service_tier": value} if value is not _MISSING else {})}
                for value in context_tiers]
    rollout = _rollout(lab, {"turn_id": str(uuid4()), "service_tier": "flex"}, *contexts)
    opening = _modern_threads(_open_codex(lab, rollout=rollout))
    result = next(step["send"]["result"] for step in opening if step.get("reply_to") == "thread")
    if wire_tier is _MISSING:
        result.pop("serviceTier")
    else:
        result["serviceTier"] = wire_tier
    _turn_reply(lab, opening)
    task = _task(service, lab, "codex")["task_id"]
    head = await_status(service, task, lambda row: row["final"])
    scope = {"operation_id": head["operation_id"], "connection_id": service.controller(task).connection}
    thread_fact = head["configuration"]["thread_settings"].get("service_tier")
    if thread_tier is None:
        assert thread_fact is None
    else:
        assert (thread_fact["value"], thread_fact["source"]) == (thread_tier, "thread/start")
        assert thread_fact["native_ref"] == scope and thread_fact["receive_seq"] > 0
    tier = head["configuration"]["effective"].get("service_tier")
    if expected is None:
        assert tier is None
    else:
        assert (tier["value"], tier["source"]) == (expected, "turn_context")
        assert tier["native_ref"] == scope and tier["rollout_line"] == 3
    assert "wire_diagnostics" not in _diagnostics(service, head)
    report = review(state.root)
    assert {model["service_tier"] for group in report["routes"]["groups"] for model in group["models"]} == {
        expected or "unknown",
    }


def test_codex_catalog_recognizes_success_with_turn_context_tier(service, lab, state):
    rollout = _rollout(lab, {"turn_id": wire.TURN_ID, "service_tier": "priority"})
    opening = _open_codex(lab, rollout=rollout)
    next(step["send"]["result"] for step in opening if step.get("reply_to") == "thread")["serviceTier"] = "default"
    _turn_reply(lab, opening)
    task = _task(service, lab, "codex")["task_id"]
    head = await_status(service, task, lambda row: row["final"])

    effectiveness = RouteEffectiveness()
    route = Route("codex", lab.env["CODEX_HOME"], "", None, "fixture")
    with state.read() as db:
        [row] = modeb_info._successful_turns(db, "codex", "default", None)
        config = modeb_info._turn_configuration(row)
        modeb_info._observe_success(effectiveness, row, config, route, state.generation.state_root_id)
    model, effort = (config["effective"][key]["value"] for key in ("model", "reasoning_effort"))
    available = effectiveness.combination(model, effort, "priority")
    assert available["availability"] == "available"
    assert available["business_outcome"]["ref"]["turn_id"] == head["turn_id"]
    assert available["configuration_evidence"]["service_tier"]["source"] == "turn_context"
    assert effectiveness.combination(model, effort, "standard") is None


def test_late_answer_rechecks_tier_after_terminal(service, lab):
    rollout = _rollout(lab, {"turn_id": wire.TURN_ID, "service_tier": "priority"})
    terminal = wire.frame("turn-completed")
    terminal["params"]["turn"].pop("items")
    terminal["params"]["turn"]["itemsView"] = "notLoaded"
    item = wire.agent_message_steps(text="late answer")[-1]["send"]["params"]["item"]
    lab.peers.plan("codex", [
        *_open_codex(lab, rollout=rollout), *wire.turn_steps(), {"send": terminal},
        {"recv": {"method": "thread/items/list", "params": {"turnId": wire.TURN_ID}}, "capture_id": "items"},
        {"gate": "before-readback"},
        {"send": {"result": {"data": [{"turnId": wire.TURN_ID, "item": item}], "nextCursor": None}},
         "reply_to": "items"}, {"gate": "keep-open"},
    ])
    task = _task(service, lab, "codex")["task_id"]
    lab.peers.wait_gate("codex", "before-readback")
    head = service.call("status", {"task_id": task})
    assert head["answer_pending"] and head["configuration"]["effective"]["service_tier"]["value"] == "priority"
    _rollout(lab, {"turn_id": wire.TURN_ID, "service_tier": "priority"},
             {"turn_id": wire.TURN_ID, "service_tier": "flex"})
    lab.peers.release("codex", "before-readback")
    head = await_status(service, task, lambda row: row["final"])
    assert "service_tier" not in head["configuration"]["effective"]


def test_settings_update_and_resume_keep_distinct_turn_evidence(service, lab):
    turn_id = str(uuid4())
    rollout = _rollout(lab, {"turn_id": wire.TURN_ID, "service_tier": "flex"},
                       {"turn_id": turn_id, "service_tier": None})
    opening = _modern_threads(_open_codex(lab, rollout=rollout))
    _turn_reply(lab, opening, before_started=[wire.settings_updated(lab.workspace, serviceTier="priority")])
    task = _task(service, lab, "codex")["task_id"]
    original = await_status(service, task, lambda row: row["final"])
    tier = original["configuration"]["thread_settings"]["service_tier"]
    assert (tier["value"], tier["source"]) == ("priority", "thread/settings/updated")
    assert tier["receive_seq"] > 0
    assert original["configuration"]["effective"]["service_tier"]["value"] == "flex"
    controller = service.controller(task)
    controller.stop()
    controller.join_after_stop(5)
    assert service.controller(task) is None

    initialize = wire.initialize_steps()
    initialize[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    fields = original["configuration"]["effective"]
    resume = _modern_threads(wire.resume_steps(lab.workspace, settings={
        "serviceTier": "flex", "model": fields["model"]["value"], "reasoningEffort": fields["reasoning_effort"]["value"],
    }))
    resume[1]["send"]["result"]["thread"]["path"] = str(rollout)
    _turn_reply(lab, [*initialize, *resume], connection=2, turn_id=turn_id)
    service.call("followup", {"task_id": task, "instruction": "next", "request_key": "after-resume"})
    head = await_status(service, task, lambda row: row["final"] and row["turn_id"] != original["turn_id"])
    tier = head["configuration"]["thread_settings"]["service_tier"]
    assert (tier["value"], tier["source"]) == ("flex", "thread/resume")
    effective = head["configuration"]["effective"]["service_tier"]
    assert (effective["value"], effective["source"], effective["rollout_line"]) == ("standard", "turn_context", 3)
    assert "wire_diagnostics" not in _diagnostics(service, head)
    history, _ = result_pages(service, task, original["turn_id"], section="configuration")
    assert json.loads(history)["effective"]["service_tier"]["value"] == "flex"


def test_unknown_wire_fields_are_counted_and_redacted_in_diagnostics_only(service, lab):
    opening = _modern_threads(_open_codex(lab))
    notice = next(step["send"] for step in opening if step.get("send", {}).get("method") == "thread/started")
    notice["params"]["thread"]["PRIVATE_EXTENSION_KEY"] = "PRIVATE_EXTENSION_VALUE"
    _turn_reply(lab, opening, before_terminal=[{"send": notice}] * 5)
    task = _task(service, lab, "codex")["task_id"]
    head = await_status(service, task, lambda row: row["final"])
    assert "wire_diagnostics" not in json.dumps(head) and "codex_observation" not in head["progress"].get("stage", {})
    diagnostics = _diagnostics(service, head)
    assert diagnostics["wire_diagnostics"] == {"groups": [{
        "code": "native_payload_unrecognized", "method": "thread/started",
        "reason": "unknown_field", "field_path": "$.thread.*", "affects_execution": False, "count": 6,
    }], "omitted": 0}
    assert "PRIVATE_EXTENSION" not in json.dumps(diagnostics)
