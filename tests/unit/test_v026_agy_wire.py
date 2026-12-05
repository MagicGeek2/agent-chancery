import json
from pathlib import Path
from copy import deepcopy

import pytest

from chancery.common import ToolError
from chancery.native import Adapter, NativeError
from chancery.native.agy import (
    automatic_callback_policy, combination_family, endpoint_warning, is_authentication_required,
    is_unsupported_model_error,
)
from chancery.permissions.review import _scope
from chancery.permissions.respond import _response
from chancery.tasks.acp_configuration import execution_configuration
from chancery.usage.native import agy_prompt_usage, scan_native


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "native" / "v026-acp"


def _frames(scenario):
    return json.loads((FIXTURES / f"{scenario}.json").read_text(encoding="utf-8"))["frames"]


def _prompt_result(frames):
    [prompt] = [frame["message"] for frame in frames if frame["message"].get("method") == "session/prompt"]
    [result] = [frame["message"]["result"] for frame in frames
                if frame["direction"] == "provider_to_client" and frame["message"].get("id") == prompt["id"]]
    return result


def _answer_chunks(frames):
    updates = (frame["message"].get("params", {}).get("update", {}) for frame in frames)
    return [update["content"]["text"] for update in updates if update.get("sessionUpdate") == "agent_message_chunk"]


def test_agy_executor_text_classifies_standalone_and_ambiguous_warnings():
    frames = _frames("agy-endpoint-error")
    result = _prompt_result(frames)
    [error] = _answer_chunks(frames)
    assert endpoint_warning([error], result) == "matched"
    assert endpoint_warning([error.strip()], result) == "matched"
    assert endpoint_warning([error[:35], error[35:]], result) == "matched"
    variant = ("⚠️ Agent executor error: HTTP status 404\n"
               "Model 'sample' is not available for the configured account. Status: Not Found")
    assert endpoint_warning([variant], result) == "matched"
    assert endpoint_warning([error, "Following that example, here are troubleshooting steps."], result) == "ambiguous"
    for chunks in (
        [f"An example provider message: {error}"],
        [f"```text{error}```"],
        ["Here is the original log:", error],
        [error + " " * 4096],
        [],
    ):
        assert not endpoint_warning(chunks, result)
    assert not endpoint_warning([error], {})
    assert not endpoint_warning([error], {"stopReason": "cancelled"})
    assert not endpoint_warning([error], {**result, "usage": {"totalTokens": 10515}})


def test_agy_structured_error_requires_explicit_endpoint_and_model_rejection():
    data = {"httpStatus": 404, "message": "Model sample is not supported by any configured account"}
    error = {"code": -32603, "message": "Native request failed", "data": data}
    assert is_unsupported_model_error(error)
    assert not is_unsupported_model_error({**error, "data": {**data, "httpStatus": 500}})
    assert not is_unsupported_model_error({**error, "data": {**data, "message": "Could not restore session"}})


def test_agy_success_with_or_without_usage_does_not_match_endpoint_error():
    frames = _frames("agy-success")
    result = _prompt_result(frames)
    chunks = _answer_chunks(frames)
    assert chunks == ["KITE-ACK"]
    assert result["stopReason"] == "end_turn"
    assert result["usage"]["totalTokens"] == 10515
    assert agy_prompt_usage(result)["total_tokens"] == 10515
    assert agy_prompt_usage({"stopReason": "end_turn", "usage": {"totalTokens": True}}) is None
    assert not endpoint_warning(chunks, result)
    assert not endpoint_warning(chunks, {"stopReason": result["stopReason"]})


def test_agy_cancellation_contains_settlement_on_the_original_prompt_response():
    frames = _frames("agy-cancel")
    [cancel] = [frame["message"] for frame in frames if frame["message"].get("method") == "session/cancel"]
    assert "id" not in cancel
    result = _prompt_result(frames)
    assert result["stopReason"] == "cancelled"
    usage = result["usage"]
    assert usage["thoughtTokens"] > 0
    assert usage["totalTokens"] == 11381 == usage["inputTokens"] + usage["outputTokens"]
    assert agy_prompt_usage(result)["total_tokens"] == 11381
    assert not endpoint_warning(_answer_chunks(frames), result)


def test_agy_usage_keeps_independent_counters_without_a_total():
    parts = agy_prompt_usage({"stopReason": "end_turn", "usage": {
        "inputTokens": 25, "outputTokens": 10, "thoughtTokens": 3,
        "cachedReadTokens": 15, "cachedWriteTokens": 0, "totalTokens": -1,
    }})
    assert parts == {
        "input_tokens": 25, "output_tokens": 10, "reasoning_output_tokens": 3,
        "cache_read_tokens": 15, "cache_write_tokens": 0, "total_tokens": None,
        "uncached_input_tokens": None,
    }


def test_kimi_late_context_update_is_separate_from_the_successful_prompt_response():
    frames = _frames("kimi-late-context-usage")
    assert _answer_chunks(frames) == ["V026-ACP-PROBE"]
    assert _prompt_result(frames) == {"stopReason": "end_turn"}
    stop, next_request, late_update = [frame["message"] for frame in frames[-3:]]
    assert stop["result"]["stopReason"] == "end_turn"
    assert next_request["method"] == "session/set_config_option"
    assert "id" not in late_update
    assert late_update["params"]["update"] == {"sessionUpdate": "usage_update", "used": 31047, "size": 1048576}


def test_agy_explicit_native_session_auth_error():
    [_, initialize_response, request, response] = [frame["message"] for frame in _frames("agy-auth-required")]
    assert initialize_response["result"]["protocolVersion"] == 1
    assert request["method"] == "session/new"
    assert response["id"] == request["id"]
    error = response["error"]
    assert is_authentication_required(error)
    assert not is_authentication_required({"code": -32000, "message": "Connection failed"})
    assert not is_authentication_required({"code": -32000.0, "message": error["message"]})
    assert not is_authentication_required({"code": -32602, "message": error["message"]})
    assert not is_authentication_required({"message": "Authentication required"})


@pytest.mark.parametrize(("sample", "method", "kind", "valid", "invalid"), [
    ("agy-permission", "session/request_permission", "permission", {"option_id": "allow"}, {"option_id": "always"}),
    ("agy-form", "elicitation/create", "question", {"content": {"q1": "2"}}, {"content": {"q1": "Birch"}}),
])
def test_agy_native_callback_payload_accepts_only_original_values(sample, method, kind, valid, invalid):
    frames = _frames(sample)
    [request] = [frame["message"] for frame in frames if frame["message"].get("method") == method]
    assert type(request["id"]) is str
    [reply] = [frame["message"]["result"] for frame in frames
               if frame["direction"] == "client_to_provider" and frame["message"].get("id") == request["id"]]
    facts = {"kind": kind, "params": request["params"]}
    assert _response(request, facts, {}, **valid)[0] == reply
    with pytest.raises(ToolError):
        _response(request, facts, {}, **invalid)


def test_agy_review_uses_complete_command_from_original_callback(tmp_path):
    frames = _frames("agy-permission")
    index = next(i for i, frame in enumerate(frames) if frame["message"].get("method") == "session/request_permission")
    request = frames[index]["message"]["params"]
    updates = [
        {"observed_sequence": i, "data": frame["message"]["params"]["update"]}
        for i, frame in enumerate(frames[:index], 1) if frame["message"].get("method") == "session/update"
    ]
    original = {"request": {"params": request, "observed_sequence": index + 1}, "updates": updates}
    scope, error = _scope(original, str(tmp_path), "agy")
    assert error is None
    assert scope["command"] == request["toolCall"]["rawInput"]["CommandLine"]
    assert scope["workspace"] == str(tmp_path)
    changed = deepcopy(original)
    changed["request"]["params"]["toolCall"]["args"]["CommandLine"] += " "
    assert _scope(changed, str(tmp_path), "agy")[0] is None


def test_agy_edit_scope_compares_raw_input_locations_and_diff(tmp_path):
    absolute = str(tmp_path / "sample.txt")
    tool = {
        "toolCallId": "sample", "kind": "edit", "name": "write_file", "rawInput": {"Path": absolute},
        "locations": [{"path": absolute}], "content": [{"type": "diff", "path": absolute, "newText": "sample"}],
    }
    tool["args"] = dict(tool["rawInput"])
    original = {"request": {"params": {"toolCall": tool}, "observed_sequence": 1}, "updates": []}
    assert _scope(original, str(tmp_path), "agy")[0]["path"] == absolute
    for field in ("content", "locations"):
        changed = deepcopy(original)
        changed["request"]["params"]["toolCall"][field][0]["path"] = "different.txt"
        assert _scope(changed, str(tmp_path), "agy") == (None, "native_input_representations_conflict")
    tool["locations"][0]["path"] = "broken\0path"
    assert _scope(original, str(tmp_path), "agy") == (None, "native_path_scope_unavailable")
    assert automatic_callback_policy(original["request"]["params"], str(tmp_path))[0] == "reject"


def test_agy_auto_permission_uses_structured_path_and_records_opaque_command(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "outside").symlink_to(tmp_path, target_is_directory=True)
    for value in ("../sample.txt", "outside/sample.txt", str(tmp_path / "sample.txt")):
        params = {"toolCall": {"rawInput": {"Path": value}}}
        assert automatic_callback_policy(params, str(workspace)) == ("reject", "outside_workspace")
    params = {"toolCall": {"rawInput": {"Path": "inside.txt"}}}
    assert automatic_callback_policy(params, str(workspace)) == ("auto-approve", "workspace_path")
    params = {"toolCall": {"rawInput": {"CommandLine": "printf example"}}}
    assert automatic_callback_policy(params, str(workspace)) == ("auto-approve", "native_path_scope_unverified")


def _agy_configuration_responses():
    return {frame["message"]["id"]: frame["message"]["result"]
            for frame in _frames("agy-success") if "result" in frame["message"]}


def test_agy_combo_uses_catalog_display_relationship_and_live_effort(tmp_path):
    responses = _agy_configuration_responses()
    original = responses[2]
    families = next(option["options"] for option in original["configOptions"] if option["id"] == "model")
    # An opaque ID can still be passed back from the native combination catalog.
    original["models"]["availableModels"].append({"modelId": "neon-medium-opaque", "name": "Gemini 4 Neon (Medium)"})
    assert combination_family(original["models"], families, "neon-medium-opaque") == ("gemini-4-neon", "Medium")
    assert combination_family(original["models"], families, "unlisted-neon-medium") is None
    adapter = Adapter("agy", {"model": "neon-medium-opaque", "agy_permission_mode": "native"}, str(tmp_path))
    calls = []

    def rpc(method, params):
        calls.append((method, params))
        return responses[min(len(calls), 4)], {"seq": len(calls)}

    configuration = adapter.open(rpc, original["sessionId"], lambda *_: None)
    assert adapter.argv[1:] == ["acp", "--stdio"]
    assert calls[0][1]["clientCapabilities"] == {"elicitation": {"form": {}}}
    assert calls[1][0:1] == ("session/resume",)
    assert [(args["configId"], args["value"]) for _, args in calls[2:-1]] == [
        ("model", "gemini-4-neon"), ("thought_level", "medium"),
    ]
    assert calls[-1] == ("session/set_mode", {"sessionId": original["sessionId"], "modeId": "default"})
    assert configuration["effective_model"] == "gemini-4-neon"
    assert configuration["effective_reasoning_effort"] == "medium"


def test_agy_partial_settings_do_not_make_next_operation_inherit_drift(tmp_path):
    responses = _agy_configuration_responses()
    adapter = Adapter("agy", {}, str(tmp_path))
    responses[2]["configOptions"] = responses[4]["configOptions"]
    configurations = _agy_configuration_responses()
    calls = []

    def rpc(method, params):
        calls.append((method, params))
        if method == "initialize":
            return responses[1], {}
        if method == "session/resume":
            return responses[2], {}
        if method == "session/set_mode":
            return configurations[4], {}
        field, value = params["configId"], params["value"]
        if field == "model":
            current = configurations[2] if value == "gemini-3.1-pro" else configurations[3]
        else:
            current = configurations[4]
        return current, {}

    adapter.open(rpc, responses[2]["sessionId"], lambda *_: None, configure=False)
    # The accepted plan must retain the prior effort when only the model changes.
    with pytest.raises(NativeError, match="Available values: low, high"):
        adapter.configure(rpc, "gemini-3.1-pro", "medium")
    assert calls[-1][1]["configId"] == "model"
    assert adapter.native_config["configOptions"][0]["currentValue"] == "gemini-3.1-pro"
    # Admission of an omitted-parameter operation supplies the last confirmed pair.
    configuration = adapter.configure(rpc, "gemini-4-neon", "medium")
    assert configuration["effective_model"] == "gemini-4-neon"
    assert configuration["effective_reasoning_effort"] == "medium"
    assert [args.get("configId") for _, args in calls[:-1]] == [None, None, "model", "model", "thought_level"]
    assert calls[-1][0] == "session/set_mode"


def test_agy_cold_attachment_does_not_use_reset_effort_for_a_missing_prior_setting(tmp_path):
    responses = _agy_configuration_responses()
    adapter = Adapter("agy", {"effective_model": "gemini-4-neon"}, str(tmp_path))
    calls = []

    def rpc(method, params):
        calls.append(method)
        return responses[len(calls)], {"seq": len(calls)}

    with pytest.raises(NativeError, match="reasoning effort was not confirmed"):
        adapter.open(rpc, responses[2]["sessionId"], lambda *_: None)
    assert calls == ["initialize", "session/resume"]


@pytest.mark.parametrize(("kind", "sample", "model", "first_effort"), [
    ("kimi-wire", "kimi-model-steps.wire.jsonl", "k3.1-pro", None),
    ("dsh-v4", "dsh-model-steps.session.jsonl", "deepseek-flash", "high"),
])
def test_turn_configuration_preserves_native_steps_without_borrowing_effort(kind, sample, model, first_effort):
    parsed, _, _ = scan_native(kind, (FIXTURES / sample).read_bytes())
    [turn] = parsed.turns
    binding = {"provider": "kimi" if kind == "kimi-wire" else "dsh",
               "task_id": "task", "operation_id": "op", "turn_id": "local-turn"}
    configuration = execution_configuration(turn, binding)
    assert configuration["fields"]["model"]["value"] == model
    assert configuration["fields"]["reasoning_effort"]["level"] == "unknown"
    first, second = configuration["steps"]
    assert first["fields"]["reasoning_effort"]["value"] == first_effort
    assert second["fields"]["reasoning_effort"]["level"] == "unknown"
    assert second["fields"]["model"]["binding"]["step_ref"] == second["step_ref"]
    assert second["fields"]["model"]["binding"]["turn_id"] == "local-turn"
