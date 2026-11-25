"""Prove the offline native peers work before any product code is available."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from queue import Queue
from threading import Thread

import pytest

from tests.peers.control import BINARIES, FIXTURES, PeerControl, recorded_steps, startup_steps


PROVIDERS = {"kimi": ["acp"], "dsh": ["--profile", "acp"]}
SHARED_SCENARIOS = {"new", "followup", "read-old-turn", "restart", "cancel", "long-output"}
EXTRA_SCENARIOS = {"kimi": {"permission", "question"}, "dsh": {"close"}}


@pytest.fixture(scope="module")
def fixtures():
    names = {f"{provider}-{scenario}.json" for provider, extra in EXTRA_SCENARIOS.items()
             for scenario in SHARED_SCENARIOS | extra}
    manifest = json.loads((FIXTURES / "manifest.json").read_bytes())
    assert set(manifest) == names
    assert (FIXTURES / "README.md").is_file()
    recordings = {}
    for name in sorted(names):
        body = (FIXTURES / name).read_bytes()
        recording = json.loads(body)
        assert sha256(body).hexdigest() == manifest[name]["sha256"], name
        assert len(recording["frames"]) == manifest[name]["frames"], name
        assert recording["format"] == "agent-chancery-acp-recording/v1"
        recordings[name.removesuffix(".json")] = recording
    assert sum(len(item["frames"]) for item in recordings.values()) == 4216
    return recordings


class WireClient:
    def __init__(self, child):
        self.child = child
        self.lines = Queue()
        self.requests = {}
        self.reader = Thread(target=self.capture, daemon=True)
        self.reader.start()

    def capture(self):
        for line in self.child.stdout:
            self.lines.put(line)
        self.lines.put(b"")

    def read(self):
        return self.lines.get(timeout=5)

    def send(self, message):
        self.child.stdin.write(json.dumps(message, ensure_ascii=False).encode("utf-8") + b"\n")
        self.child.stdin.flush()

    def finish(self, code=0):
        self.child.stdin.close()
        assert self.child.wait(timeout=5) == code, self.child.stderr.read().decode("utf-8")
        assert self.read() == b""


@contextmanager
def connect(control, provider, workspace):
    env = {"PATH": os.pathsep.join((str(Path(sys.executable).parent), os.defpath)),
           "PYTHONDONTWRITEBYTECODE": "1", **control.env}
    with subprocess.Popen([BINARIES[provider], *PROVIDERS[provider]], cwd=workspace, env=env,
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        wire = WireClient(child)
        try:
            yield wire
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)
            wire.reader.join(timeout=5)


def read_recording(wire, recording, workspace):
    """Independent ACP client: choose its own RPC IDs, send each request, check each provider frame."""
    answer = []
    history = []
    native_session = None
    terminal = None
    prompt_id = None
    close_id = None
    closed = False
    receipt = []
    for frame in recording["frames"]:
        source = json.dumps(frame["message"], ensure_ascii=False)
        escaped_workspace = json.dumps(str(workspace), ensure_ascii=False)[1:-1]
        message = json.loads(source.replace(recording["workspace"], escaped_workspace))
        method = message.get("method")
        if frame["direction"] == "client_to_provider":
            if method is not None and "id" in message:
                original = message["id"]
                if method == "initialize":
                    translated = 0
                elif method == "session/new":
                    translated = "0"
                else:
                    translated = f"client-{original}" if original % 2 else 100 + original
                message["id"] = translated
                wire.requests[original] = translated
                if method == "session/prompt":
                    prompt_id = translated
                if method in {"session/load", "session/resume"}:
                    native_session = message["params"]["sessionId"]
                if method == "session/close":
                    close_id = translated
            wire.send(message)
            receipt.append(("recv", message))
            continue

        if method is None:
            message["id"] = wire.requests[message["id"]]
        actual = json.loads(wire.read())
        # Canonical JSON comparison keeps integer, string and boolean IDs distinct.
        assert json.dumps(actual, sort_keys=True) == json.dumps(message, sort_keys=True), frame["source_seq"]
        receipt.append(("send", actual))
        if method == "session/update":
            update = actual["params"]["update"]
            if update["sessionUpdate"] == "agent_message_chunk":
                (answer if prompt_id is not None else history).append(update["content"]["text"])
        elif method is None and "result" in actual:
            if actual["id"] == prompt_id:
                terminal = actual["result"]["stopReason"]
                prompt_id = None
            if actual["id"] == close_id:
                closed = actual["result"] == {}
            native_session = actual["result"].get("sessionId", native_session)
    return {"answer": "".join(answer), "history": "".join(history), "session": native_session,
            "terminal": terminal, "closed": closed, "receipt": receipt}


def verify_pages(answer, check):
    digest = sha256(answer.encode("utf-8")).hexdigest()
    position = 0
    for page in check["pages"]:
        assert page["snapshot_sha256"] == digest
        assert page["total_characters"] == len(answer)
        assert page["offset"] == position
        position = min(len(answer), position + check.get("limit", len(answer)))
        assert page["next_offset"] == position
        assert page["eof"] is (position == len(answer))
        assert page["final"] is True
    assert position == len(answer)
    if "contains_text" in check:
        assert check["contains_text"] in answer


def verify_prompt(result, recording):
    check, = (check for check in recording["checks"] if check["kind"] == "projected_result")
    assert result["terminal"] == check["stop_reason"]
    verify_pages(result["answer"], check)


def verify_ledger(control, provider, receipt, *, connection=1):
    events = control.events(provider, connection=connection)
    assert [event["seq"] for event in events] == list(range(1, len(events) + 1))
    assert not any(event["event"] in {"error", "unexpected"} for event in events)
    seen = [(event["event"], event["message"]) for event in events if event["event"] in {"recv", "send"}]
    assert seen == receipt
    assert events[-1]["event"] == "exit" and events[-1]["code"] == 0


@pytest.mark.parametrize("provider", PROVIDERS)
def test_recorded_connection_and_restart(fixtures, tmp_path, provider):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    control = PeerControl(tmp_path / "peer")
    new, followup, read_old, restart = (f"{provider}-{phase}" for phase in
                                       ("new", "followup", "read-old-turn", "restart"))
    control.plan(provider, recorded_steps(new, followup, read_old, workspace=workspace, strict=True))
    with connect(control, provider, workspace) as wire:
        initial = read_recording(wire, fixtures[new], workspace)
        second = read_recording(wire, fixtures[followup], workspace)
        old = read_recording(wire, fixtures[read_old], workspace)
        first_pid = wire.child.pid
        wire.finish()
    verify_prompt(initial, fixtures[new])
    verify_prompt(second, fixtures[followup])
    verify_ledger(control, provider, initial["receipt"] + second["receipt"])

    # The old answer is a read-side check. There are no expectations on the peer wire.
    old_check, = fixtures[read_old]["checks"]
    assert len(old["receipt"]) == old_check["native_frames_expected"] == 0
    assert old_check["turn_from"] == new
    assert initial["answer"] == old_check["text"]
    verify_pages(initial["answer"], old_check)

    close = ("dsh-close",) if provider == "dsh" else ()
    control.plan(provider, recorded_steps(restart, *close, workspace=workspace, strict=True), connection=2)
    with connect(control, provider, workspace) as wire:
        recovered = read_recording(wire, fixtures[restart], workspace)
        assert wire.child.pid != first_pid
        closing = read_recording(wire, fixtures[close[0]], workspace) if close else None
        wire.finish()
    assert recovered["session"] == initial["session"]
    verify_prompt(recovered, fixtures[restart])
    assert recovered["history"] == (initial["answer"] + second["answer"] if provider == "kimi" else "")
    if closing:
        close_check, = fixtures[close[0]]["checks"]
        assert closing["closed"] is close_check["native_session_closed"] is True
    verify_pages(initial["answer"], old_check)
    verify_ledger(control, provider, recovered["receipt"] + (closing["receipt"] if closing else []), connection=2)


@pytest.mark.parametrize("scenario", ["kimi-cancel", "dsh-cancel", "kimi-long-output", "dsh-long-output",
                                      "kimi-permission", "kimi-question"])
def test_independent_recording(fixtures, tmp_path, scenario):
    recording = fixtures[scenario]
    provider = recording["provider"]
    control = PeerControl(tmp_path / "peer")
    control.plan(provider, recorded_steps(scenario, workspace=tmp_path, strict=True))
    with connect(control, provider, tmp_path) as wire:
        actual = read_recording(wire, recording, tmp_path)
        wire.finish()
    verify_prompt(actual, recording)
    verify_ledger(control, provider, actual["receipt"])


@pytest.mark.parametrize("provider", PROVIDERS)
def test_peer_faults_are_ordered_at_native_receipt(tmp_path, provider):
    control = PeerControl(tmp_path / "peer")
    control.plan(provider, [{"exit": 19}])
    with connect(control, provider, tmp_path) as wire:
        wire.finish(19)
    assert [event["event"] for event in control.events(provider)] == ["start", "exit"]

    prompt = {"jsonrpc": "2.0", "id": "open", "method": "session/prompt", "params": {"sessionId": "s"}}
    cancel = {"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "s"}}
    late = {"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": "s", "update": {
        "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "late"},
    }}}
    control.plan(provider, [{"recv": prompt, "exact": True}, {"gate": "received-prompt"},
                            {"recv": cancel, "exact": True}, {"hold_ms": 5}, {"send": late},
                            {"raw": "not json\n"}, {"raw_hex": "ff0a"},
                            {"raw": '{"jsonrpc":'}, {"exit": 23}], connection=2)
    with connect(control, provider, tmp_path) as wire:
        wire.send(prompt)
        control.wait_gate(provider, "received-prompt", connection=2)
        assert control.received(provider, connection=2) == [prompt]
        assert not any(event["event"] == "send" for event in control.events(provider, connection=2))
        wire.send(cancel)
        cancel_receipt = control.wait_for(provider, lambda item: item.get("message") == cancel, connection=2)
        control.release(provider, "received-prompt", connection=2)
        assert json.loads(wire.read()) == late
        assert wire.read() == b"not json\n"
        assert wire.read() == b"\xff\n"
        assert wire.read() == b'{"jsonrpc":'
        wire.finish(23)
    events = control.events(provider, connection=2)
    order = {event["event"]: event["seq"] for event in events}
    assert order["gate_waiting"] < cancel_receipt["seq"] < order["gate_open"]
    assert order["gate_open"] < order["hold_waiting"] < order["hold_done"] < order["send"] < order["raw"] < order["exit"]
    gate_open = next(event for event in events if event["event"] == "gate_open")
    assert (gate_open["pending_frames"], gate_open["pending_bytes"]) == (1, 0)
    assert not any(event["event"] in {"error", "unexpected"} for event in events)


def test_disconnect_can_precede_process_exit(tmp_path):
    control = PeerControl(tmp_path / "peer")
    diagnostic = "offline provider diagnostic\n"
    control.plan("dsh", [{"stderr": diagnostic}, {"close_stdout": True}, {"gate": "exit"}, {"exit": 17}])
    with connect(control, "dsh", tmp_path) as wire:
        assert wire.read() == b""
        control.wait_gate("dsh", "exit")
        assert wire.child.poll() is None
        control.release("dsh", "exit")
        assert wire.child.wait(timeout=5) == 17
        assert wire.child.stderr.read().decode("utf-8") == diagnostic
    assert [event["event"] for event in control.events("dsh")] == [
        "start", "stderr", "stdout_closed", "gate_waiting", "gate_open", "exit",
    ]


def test_recorded_permission_update_can_arrive_before_reply(fixtures, tmp_path):
    control = PeerControl(tmp_path / "peer")
    recording = fixtures["kimi-permission"]
    expected_request, expected_reply, expected_update = (recording["frames"][index]["message"]
                                                         for index in (80, 82, 83))
    assert expected_request["method"] == "session/request_permission" and expected_request["id"] == 0
    assert expected_update["params"]["update"]["toolCallId"] == expected_request["params"]["toolCall"]["toolCallId"]
    steps = recorded_steps("kimi-permission", workspace=tmp_path, strict=True)
    reply = deepcopy(steps[82])
    reply["recv"]["result"]["outcome"]["optionId"] = "approve_once"
    control.plan("kimi", [steps[80], {"gate": "update"}, steps[83], {"gate": "reply"}, reply])
    with connect(control, "kimi", tmp_path) as wire:
        assert json.loads(wire.read()) == expected_request
        control.wait_gate("kimi", "update")
        assert control.received("kimi") == []
        control.release("kimi", "update")
        assert json.loads(wire.read()) == expected_update
        control.wait_gate("kimi", "reply")
        assert control.received("kimi") == []
        control.release("kimi", "reply")
        sent_reply = deepcopy(expected_reply)
        sent_reply["result"]["outcome"]["optionId"] = "approve_once"
        wire.send(sent_reply)
        wire.finish()
    verify_ledger(control, "kimi", [("send", expected_request), ("send", expected_update), ("recv", sent_reply)])


def test_peer_does_not_coerce_rpc_ids_or_ignore_extra_actions(tmp_path):
    peer = PeerControl(tmp_path / "peer")
    peer.plan("kimi", [
        {"recv": {"method": "session/prompt"}, "capture_id": "prompt"},
        {"send": {"method": "session/request_permission", "id": 0}, "capture_id": "approval-int"},
        {"send": {"method": "session/request_permission", "id": "0"}, "capture_id": "approval-text"},
        {"recv": {"result": {"outcome": "deny"}}, "reply_to": "approval-text"},
        {"recv": {"result": {"outcome": "allow"}}, "reply_to": "approval-int"},
        {"send": {"result": {"stopReason": "end_turn"}}, "reply_to": "prompt"},
    ])
    with connect(peer, "kimi", tmp_path) as wire:
        wire.send({"jsonrpc": "2.0", "id": 0, "method": "session/prompt"})
        assert type(json.loads(wire.read())["id"]) is int
        assert json.loads(wire.read())["id"] == "0"
        wire.send({"jsonrpc": "2.0", "id": "0", "result": {"outcome": "deny"}})
        wire.send({"jsonrpc": "2.0", "id": 0, "result": {"outcome": "allow"}})
        assert json.loads(wire.read()) == {"jsonrpc": "2.0", "id": 0, "result": {"stopReason": "end_turn"}}
        extra = {"jsonrpc": "2.0", "method": "session/cancel"}
        wire.send(extra)
        wire.finish(code=1)
    assert peer.received("kimi", method="session/cancel") == [extra]
    assert any(event["event"] == "unexpected" and event.get("message") == extra for event in peer.events("kimi"))


@pytest.mark.parametrize("provider,option,value", [("kimi", "mode", "auto"), ("dsh", "reasoning_effort", "low")])
def test_peer_startup_extra_configuration_is_optional(tmp_path, provider, option, value):
    control = PeerControl(tmp_path / "peer")
    workspace = tmp_path / "work"
    workspace.mkdir()
    for connection, configure in enumerate((False, True), 1):
        session = f"sample-{connection}"
        control.plan(provider, startup_steps(provider, workspace, session_id=session) + [
            {"recv": {"method": "session/prompt", "params": {"sessionId": session}}, "capture_id": "prompt"},
            {"send": {"result": {"stopReason": "end_turn"}}, "reply_to": "prompt"},
        ], connection=connection)
        with connect(control, provider, workspace) as wire:
            wire.send({"jsonrpc": "2.0", "method": "initialize", "id": 0, "params": {"protocolVersion": 1}})
            assert json.loads(wire.read())["id"] == 0
            wire.send({"jsonrpc": "2.0", "method": "session/new", "id": "0", "params": {
                "cwd": str(workspace.resolve()), "mcpServers": [],
            }})
            assert json.loads(wire.read())["result"]["sessionId"] == session
            if configure:
                wire.send({"jsonrpc": "2.0", "method": "session/set_config_option", "id": 1, "params": {
                    "sessionId": session, "configId": option, "value": value,
                }})
                options = json.loads(wire.read())["result"]["configOptions"]
                assert next(item for item in options if item["id"] == option)["currentValue"] == value
            wire.send({"jsonrpc": "2.0", "method": "session/prompt", "id": 2, "params": {"sessionId": session}})
            assert json.loads(wire.read()) == {"jsonrpc": "2.0", "id": 2, "result": {"stopReason": "end_turn"}}
            wire.finish()
        assert len(control.received(provider, connection=connection, method="session/set_config_option")) == int(configure)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_functional_replay_can_skip_recorded_configuration(fixtures, tmp_path, provider):
    scenario = f"{provider}-new"
    recording = deepcopy(fixtures[scenario])
    control = PeerControl(tmp_path / "peer")
    control.plan(provider, recorded_steps(scenario, workspace=tmp_path, negotiate=True))
    prompt = next(index for index, frame in enumerate(recording["frames"])
                  if frame["message"].get("method") == "session/prompt")
    # The first four frames are initialize and new plus their replies.
    recording["frames"] = recording["frames"][:4] + recording["frames"][prompt:]
    with connect(control, provider, tmp_path) as wire:
        actual = read_recording(wire, recording, tmp_path)
        wire.finish()
    verify_prompt(actual, recording)
    verify_ledger(control, provider, actual["receipt"])
