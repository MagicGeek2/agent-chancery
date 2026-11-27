import hashlib
import json
import os
import queue
import signal
import sys
from pathlib import Path

import pytest

from chancery import __version__
from chancery.native import Adapter, NativeError, Transport, automatic_permission, compose_prompt, encode, provider_status


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "native"


def _recording(name):
    return json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))


def _initialization_steps(recording):
    responses = {}
    requests = []
    for frame in recording["frames"]:
        message = frame["message"]
        if frame["direction"] == "client_to_provider":
            if message["method"] == "session/prompt":
                break
            requests.append(message)
        elif "result" in message:
            responses[message["id"]] = message["result"]
    return [(request, responses[request["id"]]) for request in requests]


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
@pytest.mark.parametrize("scenario", ["new", "restart"])
def test_native_session_setup_matches_recording(provider, scenario, tmp_path, monkeypatch):
    home = tmp_path / "home"
    monkeypatch.setenv("KIMI_CODE_HOME", str(home))
    settings = {"kimi_permission_mode": "default", "dsh_permission_policy": "reject", "dsh_home": str(home)}
    recording = _recording(f"{provider}-{scenario}")
    steps = _initialization_steps(recording)
    start_result = steps[1][1]
    session_id = start_result.get("sessionId") or steps[1][0]["params"]["sessionId"]
    if scenario == "restart":
        settings["effective_model"] = next(step["currentValue"] for step in start_result["configOptions"]
                                           if step["id"] == "model")
    adapter = Adapter(provider, settings, str(tmp_path))
    calls = []
    binding = []

    def bind(identity, log_root_ref, evidence):
        assert len(calls) == 2
        binding.append((identity, log_root_ref, evidence))

    def rpc(method, params):
        index = len(calls)
        request, response = steps[index]
        expected = dict(request["params"])
        if method == "initialize":
            expected["clientInfo"] = {"name": "agent-chancery", "version": __version__}
        if "cwd" in expected:
            expected["cwd"] = str(tmp_path)
        assert method == request["method"]
        assert params == expected
        if method == "session/set_config_option":
            assert binding
        calls.append(method)
        return response, {"seq": 2 * (index + 1)}

    configuration = adapter.open(rpc, session_id if scenario == "restart" else None, bind)
    assert len(calls) == len(steps)
    assert binding == [
        (session_id, str(home / "sessions"), {
            "initialization_ref": {"seq": 2},
            "session_start_basis": {"seq": 4},
            "session_start_method": steps[1][0]["method"],
        })
    ]
    assert adapter.home_ref == str(home)
    assert adapter.session_id == configuration["session_id"] == session_id
    assert configuration["config_options"] == steps[-1][1]["configOptions"]
    assert configuration["effective_model"]
    assert configuration["requested_model"] is None
    if provider == "dsh":
        assert adapter.env["DSH_HOME"] == str(home)
        assert configuration["effective_reasoning_effort"] == "high"
        assert configuration["permission_policy"] == "reject"
    else:
        assert configuration["mode"] == "default"


def test_dsh_model_resolves_unique_native_display_name(tmp_path):
    steps = _initialization_steps(_recording("dsh-new"))
    model_option = steps[1][1]["configOptions"][0]
    choice = model_option["options"][0]["options"][0]
    adapter = Adapter("dsh", {"model": choice["name"]}, str(tmp_path))
    calls = iter(steps)

    def rpc(method, params):
        request, result = next(calls)
        assert method == request["method"]
        if method == "session/set_config_option":
            assert params == request["params"]
        return result, {"seq": request["id"]}

    configuration = adapter.open(rpc, None, lambda *_: None)
    assert configuration["requested_model"] == choice["name"]
    assert configuration["effective_model"] == choice["value"]


def test_kimi_recovery_rejects_mismatched_identity_with_original_evidence(tmp_path):
    adapter = Adapter("kimi", {}, str(tmp_path))
    result = {"sessionId": "other"}

    def rpc(method, _):
        if method == "initialize":
            return {"protocolVersion": 1, "agentCapabilities": {"loadSession": True}}, {"seq": 2}
        return result, {"seq": 4}

    with pytest.raises(NativeError) as caught:
        adapter.open(rpc, "original", lambda *_: pytest.fail("Mismatched identity was bound"))
    assert caught.value.raw_error == result
    assert caught.value.native_record_ref == {"seq": 4}
    assert adapter.session_id is None


def test_permission_selects_original_one_shot_and_cancels_ambiguity():
    options = [
        {"kind": "allow_once", "optionId": "grant"},
        {"kind": "allow_always", "optionId": "permanent"},
        {"kind": "reject_once", "optionId": "decline"},
    ]
    assert automatic_permission({"options": options}, "auto-approve") == (
        {"outcome": {"outcome": "selected", "optionId": "grant"}}, None,
    )
    assert automatic_permission({"options": options}, "reject") == (
        {"outcome": {"outcome": "selected", "optionId": "decline"}}, None,
    )
    for invalid in (
        None, options + [options[0]], options[1:], options + [{"kind": "allow_once"}],
        options + [{"kind": "reject_always", "optionId": "grant"}],
    ):
        reply, error = automatic_permission({"options": invalid}, "auto-approve")
        assert reply == {"outcome": {"outcome": "cancelled"}}
        assert error


def test_prompt_assembly_matches_provider_conventions():
    assert compose_prompt("kimi", "ask", "背景") == "ask\n\nContext supplied by the delegating agent:\n背景"
    assert compose_prompt("dsh", "ask", "背景", "限制").endswith(
        "Context supplied by the delegating agent:\n背景\n\nConstraints supplied by the delegating agent:\n限制"
    )


def test_provider_probe_reports_installation_only(tmp_path):
    binary = tmp_path / "dsh-version-peer"
    binary.write_text('#!/bin/sh\n[ "$#" -eq 1 ] && [ "$1" = --version ] || exit 1\nprintf "dsh 9.3.7\\n"\n')
    binary.chmod(0o700)
    report = provider_status("dsh", {"dsh_binary": str(binary), "dsh_permission_policy": "reject"}, timeout=30)
    assert report["version"] == "dsh 9.3.7"
    assert report["permission_policy"] == "reject"
    assert report["availability"] == "not_live_verified"
    assert provider_status("kimi", {"kimi_binary": str(tmp_path / "missing")})["installed"] is False


def _transport(tmp_path, source, *, write_timeout=2):
    frames = queue.Queue()
    transport = Transport(
        [sys.executable, "-c", source], str(tmp_path), os.environ,
        lambda raw, message: frames.put((raw, message)), write_timeout=write_timeout,
    )
    transport.start()
    return transport, frames


def test_transport_preserves_bytes_and_drains_stderr_during_large_write(tmp_path):
    source = """
import hashlib, os, sys
os.write(2, b'a' * 80000 + b'tail')
data = sys.stdin.buffer.readline()
print('{"id":0,"sha":"'+hashlib.sha256(data).hexdigest()+'"}', flush=True)
os.write(1, b'\\xff\\n[]\\n{"unterminated":true}')
"""
    transport, frames = _transport(tmp_path, source)
    raw = encode({"id": "0", "text": "原" * 160_000})
    try:
        transport.send(raw)
        answer_raw, answer = frames.get(timeout=4)
        assert answer_raw.endswith(b"\n")
        assert answer == {"id": 0, "sha": hashlib.sha256(raw).hexdigest()}
        assert frames.get(timeout=2) == (b"\xff\n", None)
        assert frames.get(timeout=2) == (b"[]\n", None)
        assert frames.get(timeout=2) == (b'{"unterminated":true}', None)
        assert frames.get(timeout=2) == (None, None)
    finally:
        resources = transport.shutdown()
    assert resources["process_exit_code"] == 0
    assert resources["resources_released"] and resources["stdout_eof"]
    stderr = resources["stderr"]
    assert stderr["bytes_received"] == 80_004
    assert stderr["bytes_dropped"] == 80_004 - stderr["max_bytes"]
    assert stderr["tail"].endswith("tail") and stderr["eof"]


@pytest.mark.parametrize("prefix_bytes", [0, 3])
def test_transport_distinguishes_no_write_from_partial_and_prevents_splicing(tmp_path, monkeypatch, prefix_bytes):
    transport, frames = _transport(tmp_path, "import sys; print(sys.stdin.buffer.read().hex(), flush=True)")
    stream = transport._process.stdin
    write = stream.write
    fail = True

    def failing_write(payload):
        nonlocal fail
        if prefix_bytes and fail:
            fail = False
            return write(payload[:prefix_bytes])
        raise BrokenPipeError("simulated pipe failure")

    try:
        with monkeypatch.context() as override:
            override.setattr(stream, "write", failing_write)
            with pytest.raises(NativeError) as caught:
                transport.send(b"abcde\n")
        assert caught.value.write_status == ("unknown" if prefix_bytes else "not_written")
        if prefix_bytes:
            with pytest.raises(NativeError) as refused:
                transport.send(b"second\n")
            assert refused.value.write_status == "not_written"
        else:
            transport.send(b"second\n")
    finally:
        resources = transport.shutdown()
    expected = b"abc" if prefix_bytes else b"second\n"
    assert frames.get(timeout=2) == (expected.hex().encode() + b"\n", None)
    assert resources["resources_released"]


def test_transport_reaps_child_that_ignores_term(tmp_path):
    source = "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print('{}', flush=True); time.sleep(10)"
    transport, frames = _transport(tmp_path, source)
    try:
        assert frames.get(timeout=2) == (b"{}\n", {})
    finally:
        resources = transport.shutdown(timeout=0.6)
    assert resources["controller_terminated"] and resources["resources_released"]
    assert resources["process_exit_code"] == -signal.SIGKILL
