import json

import pytest

from tests.peers.codex_frames import history_steps, initialize_steps, steer_steps
from tests.peers.control import FIXTURES, PeerControl, recorded_steps, startup_steps, validate_step, validate_steps


@pytest.mark.parametrize("step", [
    {"recv": {"method": "session/prompt"}, "capture_id": "prompt", "exact": False,
     "params_absent": ("cursor",), "capture_params": {"clientUserMessageId": "client-id"}},
    {"recv": {"result": {}}, "reply_to": "callback", "exact": True},
    {"send": {"method": "session/request_permission", "id": 0}, "capture_id": "callback"},
    {"send": {"result": None}, "reply_to": "prompt", "source": {"source_seq": 1}},
    {"send": {"result": {}}, "single_writer": {"conflict": {"error": {}}, "source": {}},
     "spawn_orphan_tool": False, "trailing_prefix": '{"id":'},
    {"respond_to": {"recv": {"method": "thread/read"}, "send": {"error": {"code": -32602}},
                    "params_absent": ["cursor"]}, "optional_reply": True},
    {"gate": "before_reply-1", "fault": "held"},
    {"mark": "ready"},
    {"hold_ms": 2.5},
    {"raw": "deliberately invalid JSON\n"},
    {"raw_hex": "ff0a"},
    {"stderr": "diagnostic\n"},
    {"close_stdout": True},
    {"exit": 17},
    {"configure": {"session_id": "session", "options": []}},
])
def test_valid_step(step):
    validate_step(step)


@pytest.mark.parametrize(("step", "exception", "message"), [
    ({"recive": {}}, ValueError, "unknown peer step keys: 'recive'"),
    ({"send": {}, "send_raw": ""}, ValueError, "unknown peer step keys: 'send_raw'"),
    ({"sleep": 1, "rule": {}}, ValueError, "unknown peer step keys: 'rule', 'sleep'"),
    ([], TypeError, "peer step must be a dict"),
    ({}, ValueError, "peer step needs exactly one operation"),
    ({"recv": {}, "send": {}}, ValueError, r"peer step needs exactly one operation.*recv.*send"),
    ({"raw": "", "raw_hex": ""}, ValueError, r"peer step needs exactly one operation.*raw.*raw_hex"),
    ({"exit": 0, "gate": "finish"}, ValueError, r"peer step needs exactly one operation.*exit.*gate"),
    ({"gate": "finish", "reply_to": "request"}, ValueError, "gate step does not support reply_to"),
    ({"gate": ""}, ValueError, "invalid peer file or gate name"),
    ({"gate": 1}, TypeError, "gate must be str"),
    ({"exit": "17"}, TypeError, "exit must be int"),
    ({"exit": True}, TypeError, "exit must be int"),
    ({"raw": b"native bytes"}, TypeError, "raw must be str"),
    ({"hold_ms": "10"}, TypeError, "hold_ms must be int or float"),
    ({"recv": []}, TypeError, "recv must be dict"),
    ({"send": None}, TypeError, "send must be dict"),
    ({"close_stdout": False}, ValueError, "close_stdout must be True"),
    ({"close_stdout": 1}, TypeError, "close_stdout must be bool"),
    ({"recv": {}, "params_absent": ["cursor", 1]}, TypeError, "params_absent must contain strings"),
    ({"recv": {}, "capture_params": {"id": 1}}, TypeError, "capture_params must map strings to strings"),
    ({"send": {}, "spawn_orphan_tool": "yes"}, TypeError, "spawn_orphan_tool must be bool"),
    ({"respond_to": "thread/read"}, TypeError, "respond_to must be dict"),
    ({"respond_to": {"send": {"result": {}}}}, TypeError, r"respond_to\.recv must be dict"),
    ({"respond_to": {"recv": {}, "send": {"result": {}}}}, TypeError, r"respond_to\.recv\.method must be str"),
    ({"respond_to": {"recv": {"method": "thread/read"}, "send": {}}}, ValueError,
     r"respond_to\.send must include result or error"),
    ({"configure": {"session_id": "session", "options": {}}}, TypeError, r"configure\.options must be list or tuple"),
])
def test_plan_rejects_bad_step_before_writing(tmp_path, step, exception, message):
    control = PeerControl(tmp_path / "peer")
    with pytest.raises(exception, match=f"peer plan step 1: {message}"):
        control.plan("codex", [{"gate": "start", "fault": "planned"}, step])
    assert not control.root.exists()
    assert control.required_faults == {}


def test_recorded_steps_validate(tmp_path):
    manifest = json.loads((FIXTURES / "manifest.json").read_text(encoding="utf-8"))
    for scenario in manifest:
        validate_steps(recorded_steps(scenario, workspace=tmp_path, strict=True, timing=True))


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("negotiate", [False, True])
def test_startup_steps_validate(tmp_path, provider, resume, negotiate):
    validate_steps(startup_steps(provider, tmp_path, session_id="test-session", resume=resume, negotiate=negotiate))


def test_codex_frame_steps_validate(tmp_path):
    validate_steps([*initialize_steps(), *steer_steps("continue"), *history_steps(tmp_path)])
