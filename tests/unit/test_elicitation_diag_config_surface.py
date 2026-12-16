"""Exercise the review and read entry points through MCP stdio and the watch CLI."""

import json
from pathlib import Path

import pytest

from chancery.api.schema import TOOL_SCHEMAS, validate
from chancery.common import ToolError, digest
from chancery.hosts.render import DIAGNOSTICS_READ_HINT, REQUEST_REPLY_HINT, notification_frame
from peers import codex_frames
from peers.control import BINARIES
from tests.contract.mcp_cases import eventually, pages, ref, refused
from tests.contract.test_v026_native_watch import _watch_argv
from tests.contract.v024_codex_cases import final_turn
from tests.unit.test_modeb_provider import _acp_answer, _open_acp, _open_codex
from tests.unit.test_v026_codex_execution import rollout_file, write_rollout


DIGESTS = ("review_sha256", "source_snapshot_sha256")


def _call(mcp, tool, **args):
    body = mcp.call(tool, **args)
    assert "code" not in body, body
    return body


def _pending(mcp, task_id):
    value = eventually(lambda: _call(mcp, "wait", task_id=task_id, seconds=.1),
                       lambda head: any(request["respondable"] for request in head["pending_requests"]))
    request, = value["pending_requests"]
    return request


def _terminal(mcp, task_id, operation_id=None):
    return eventually(lambda: _call(mcp, "wait", task_id=task_id, seconds=.1),
                      lambda head: head["prompt_terminal"] and operation_id in (None, head["operation_id"]))


def test_observation_ended_with_live_owner_keeps_diagnostics_without_reply_entry(default_lab):
    lab = default_lab
    lab.peers.plan("codex", [*_open_codex(lab), *codex_frames.turn_steps(), *codex_frames.history_steps(lab.workspace),
                             codex_frames.callback_step("mcp-admission-request", workspace=lab.workspace, rpc_id=7),
                             {"gate": "disconnect"}, {"close_stdout": True}, {"gate": "keep-open"}])
    mcp = lab.serve("--codex-binary", BINARIES["codex"])
    task_id = mcp.dispatch("codex")["task_id"]
    original = _pending(mcp, task_id)
    assert original["respondable"] and original["request_read"]
    assert _call(mcp, "status", task_id=task_id)["hint"] == REQUEST_REPLY_HINT

    lab.peers.release("codex", "disconnect")
    ended = eventually(lambda: _call(mcp, "wait", task_id=task_id, seconds=.1),
                       lambda head: head.get("observation_ended") is True)
    assert ended["state"] == "unknown" and ended["attached"] is True
    [request] = ended["pending_requests"]
    assert request["request_id"] == original["request_id"] and request["respondable"] is False
    assert "request_read" not in request and ended["hint"] == DIAGNOSTICS_READ_HINT
    entry = ended["diagnostics_read"]
    diagnostics = _call(mcp, entry["tool"], **entry["arguments"])
    assert ref(diagnostics) == ref(ended) and diagnostics["source"] == "diagnostics"
    assert "native_connection_lost" in diagnostics["text"]


def test_modeb_form_reply_from_watch_original_and_option_review(default_lab):
    lab = default_lab
    decisions = [("form-deny", {"action": "decline"}), ("form-allow", {"action": "accept", "content": {}}),
                 ("form-cancel", {"action": "cancel"}), ("command", {"decision": "accept"})]
    steps = [*_open_codex(lab), *codex_frames.turn_steps(), *codex_frames.history_steps(lab.workspace)]
    for rpc_id, decision in decisions:
        name = "command-request" if rpc_id == "command" else "mcp-admission-request"
        steps += [codex_frames.callback_step(name, workspace=lab.workspace, rpc_id=rpc_id),
                  {"recv": {"id": rpc_id, "result": decision}, "exact": True}, codex_frames.resolved_step(rpc_id)]
    lab.peers.plan("codex", [*steps, *codex_frames.completed_steps(text="Offline approval replies received"),
                             {"gate": "keep-open"}])
    env = {"DSH_SESSION_ID": "review-surface-test"}
    mcp = lab.serve("--codex-binary", BINARIES["codex"],
                    client_name="dsh-mcp-client", env=env)
    receipt = mcp.dispatch("codex")
    task_id = receipt["task_id"]

    watch = lab.cli(*_watch_argv(receipt)[1:], env=env)
    assert watch.returncode == 0 and len(watch.stdout.encode()) <= 1024, watch
    notice = json.loads(watch.stdout)
    assert notice["event"] == "needs_interaction" and "核对授权后答复" in notice["hint"]
    link = notice["request_read"]
    assert link == {"tool": "result", "arguments": {"task_id": task_id, "request_id": notice["request_id"], "offset": 0}}
    first_page = _call(mcp, link["tool"], **link["arguments"])
    assert ref(first_page) == notice["ref"]
    assert first_page["eof"] and first_page["source_snapshot_sha256"] == digest(first_page["text"])
    document = json.loads(first_page["text"])
    assert document["request"]["params"]["_meta"]["codex_approval_kind"] == "mcp_tool_call"
    readback = _call(mcp, "wait", **notice["read"]["arguments"])
    assert readback["request_read"] == link and readback["ref"] == notice["ref"]

    for rpc_id, decision in decisions:
        request = _pending(mcp, task_id)
        entry = request["request_read"]
        original = _call(mcp, entry["tool"], **entry["arguments"])
        ids = {key: original[key] for key in ("task_id", "request_id")}
        digests = {key: original[key] for key in DIGESTS}
        assert original["eof"] and {key: request[key] for key in DIGESTS} == digests
        if rpc_id == "command":
            assert request["options"]
            refused(mcp.call("respond", **ids, **digests, action="decline"), "invalid_params")
            answer = {"option_id": "accept"}
        else:
            assert request["kind"] == "permission" and request["options"] == []
            refused(mcp.call("respond", **ids, **digests, option_id="accept"), "invalid_params")
            if rpc_id == "form-allow":
                refused(mcp.call("respond", **ids, **digests, content={}), "invalid_params")
                refused(mcp.call("respond", **ids, **digests, action="accept", content={"unoffered": "value"}),
                        "invalid_params")
            answer = decision
        for key in DIGESTS:
            single = {field: value for field, value in digests.items() if field != key}
            refused(mcp.call("respond", **ids, **single, **answer), "permission_review_required")
            refused(mcp.call("respond", **ids, **(digests | {key: "0" * 64}), **answer), "permission_review_required")
        response = _call(mcp, "respond", **ids, **digests, **answer)
        assert response["write_status"] == "written" and ref(response) == ref(original)
    assert _terminal(mcp, task_id)["terminal_kind"] == "completed"
    replies = [(row["id"], row["result"]) for row in lab.peers.received("codex") if "id" in row and "result" in row]
    assert replies == decisions


def test_original_diagnostics_after_followup_and_configuration_summary(default_lab, record_property):
    lab = default_lab
    session = "original-dsh"
    failure = {"send": {"error": {"code": -32603, "message": "Second turn only"}}, "reply_to": "prompt"}
    lab.peers.plan("dsh", [*_open_acp("dsh", session), *_acp_answer(session, "Original answer"), {"gate": "open"}])
    lab.peers.plan("dsh", [*_open_acp("dsh", session, followup=True), failure], connection=2)
    lab.peers.plan("dsh", [*_open_acp("dsh", "other-dsh"), *_acp_answer("other-dsh", "Other task")], connection=3)
    mcp = lab.serve()
    task = mcp.dispatch("dsh")["task_id"]
    first = _terminal(mcp, task)
    selector = {"task_id": task, "turn_id": first["turn_id"], "section": "diagnostics"}
    initial = _call(mcp, "result", **selector, limit=17)
    assert not initial["eof"]
    sequel = _call(mcp, "followup", task_id=task, instruction="Read the next round", request_key="second")
    second = _terminal(mcp, task, sequel["operation_id"])
    assert second["state"] == "failed" and second["turn_id"] != first["turn_id"]
    old_page = _call(mcp, "result", **selector, offset=initial["next_offset"], snapshot_sha256=initial["snapshot_sha256"])
    assert old_page["eof"] and ref(old_page) == ref(first)
    assert digest(initial["text"] + old_page["text"]) == initial["snapshot_sha256"]
    refused(mcp.call("result", **selector, offset=initial["next_offset"], snapshot_sha256="0" * 64), "snapshot_changed")
    diagnostics = _call(mcp, "result", **second["diagnostics_read"]["arguments"])
    assert ref(diagnostics) == ref(second)
    earlier = json.loads(initial["text"] + old_page["text"])
    later = json.loads(diagnostics["text"])
    all_or_current = _call(mcp, "result", task_id=task, section="diagnostics")
    assert earlier["terminal_basis"]["native_state"] == "end_turn"
    assert later["terminal_basis"]["native_state"] == "native_rpc_error"
    assert all_or_current["text"] == diagnostics["text"]
    refused(mcp.call("result", task_id=task, section="diagnostics", offset=initial["next_offset"],
                     snapshot_sha256=initial["snapshot_sha256"]), "invalid_params")
    other = _terminal(mcp, mcp.dispatch("dsh", key="other")["task_id"])
    refused(mcp.call("result", **(selector | {"turn_id": other["turn_id"]})), "binding_mismatch")
    refused(mcp.call("result", **selector, view="summary"), "invalid_params")

    config = selector | {"section": "configuration"}
    full_rpc = mcp.begin_call("result", **config)
    full = mcp.receive_call(full_rpc)
    summary_rpc = mcp.begin_call("result", **config, view="summary")
    summary = mcp.receive_call(summary_rpc)
    assert summary["eof"] and ref(summary) == ref(first)
    assert _call(mcp, "result", **config, view="full")["text"] == full["text"]
    full_size, summary_size = mcp.wire_size(full_rpc), mcp.wire_size(summary_rpc)
    record_property("configuration_full_wire_bytes", full_size)
    record_property("configuration_summary_wire_bytes", summary_size)
    assert summary_size < 2048 and summary_size * 3 < full_size * 2
    compact = json.loads(summary["text"])
    dimensions = {"harness", "route", "model_origin", "account_scope"}
    assert {name: summary["subject"][name] for name in dimensions} == {
        name: full["subject"][name] for name in dimensions
    }
    assert set(summary["subject"]) == dimensions
    assert full["subject"]["model"] == {
        "level": "native_confirmed", "value": compact["effective"]["fields"]["model"]["value"]
    }
    assert summary["delegation"] == full["delegation"]
    assert compact.keys() == {"effective", "requested"} and compact["effective"].keys() == {"fields"}
    full_config = json.loads(full["text"])
    original = full_config
    requested = original["requested"]
    expected_mode = requested["resolved"]["permissions.mode"]
    assert compact["requested"]["permissions.mode"] == expected_mode
    evidence = original["effective"].get("fields", original["effective"])
    fields = compact["effective"]["fields"]
    for key in ("model", "reasoning_effort"):
        assert {"value", "source", "level"} <= fields[key].keys() <= {"value", "source", "level", "reason"}
        if key in evidence:
            assert fields[key] == {name: evidence[key][name] for name in fields[key]}
        if fields[key]["level"] == "unknown":
            assert fields[key]["reason"]
    page, text = pages(mcp, "result", **config, view="summary", limit=127)
    assert page["snapshot_sha256"] == summary["snapshot_sha256"] and text == summary["text"]


def test_configuration_summary_omits_large_native_step_evidence(lab, record_property):
    rollout = rollout_file(Path(lab.env["CODEX_HOME"]))
    samples = [(codex_frames.TURN_ID, "offline-observed-model", "high", None)] * 9
    write_rollout(rollout, *samples)
    finish = final_turn(lab)
    read = next(step["respond_to"] for step in finish if step.get("respond_to", {}).get("recv", {}).get("method") == "thread/read")
    read["send"]["result"]["thread"]["path"] = str(rollout)
    lab.peers.plan("codex", [*_open_codex(lab, rollout=rollout), *codex_frames.turn_steps(), *finish])
    mcp = lab.serve("--codex-binary", BINARIES["codex"])
    task = mcp.dispatch("codex")["task_id"]
    head = _terminal(mcp, task)
    args = {"task_id": task, "turn_id": head["turn_id"], "section": "configuration"}

    def read_full():
        rpc = mcp.begin_call("result", **args, limit=16000)
        page = mcp.receive_call(rpc)
        assert page["eof"], page
        return json.loads(page["text"])["effective"], mcp.wire_size(rpc)

    effective, full_size = eventually(read_full, lambda item: len(item[0].get("steps", [])) == len(samples), timeout=6)
    assert full_size >= 14 * 1024 and len(effective["steps"]) == len(samples)
    record_property("large_configuration_full_wire_bytes", full_size)
    rpc = mcp.begin_call("result", **args, view="summary")
    summary = mcp.receive_call(rpc)
    assert summary["eof"] and mcp.wire_size(rpc) < 2048
    record_property("large_configuration_summary_wire_bytes", mcp.wire_size(rpc))
    assert json.loads(summary["text"])["effective"] == {"fields": {
        name: {key: value for key, value in evidence.items() if key in {"value", "level", "source", "reason"}}
        for name, evidence in effective.items() if name in ("model", "reasoning_effort", "service_tier",
                                                                "permissions.sandbox", "permissions.approval_policy")
    }}


def test_result_discovery_and_validation_share_turn_sections():
    schema = TOOL_SCHEMAS["result"]
    rule, = [clause for clause in schema["allOf"] if clause["if"] == {"required": ["turn_id"]}]
    supported = rule["then"]["properties"]["section"]["enum"]
    assert "diagnostics" in supported
    for section in schema["properties"]["section"]["enum"]:
        args = {"task_id": "task", "turn_id": "turn", "section": section}
        if section in supported:
            validate("result", args)
        else:
            with pytest.raises(ToolError, match=f"section={section}.*section=diagnostics") as error:
                validate("result", args)
            assert error.value.details == {"field": "turn_id", "reason": "unsupported_section"}
    assert schema["properties"]["view"]["default"] == TOOL_SCHEMAS["tasks"]["properties"]["view"]["default"] == "full"


def test_dsh_notification_retains_request_read_when_hint_does_not_fit():
    item = {"event": "needs_interaction", "kind": "permission", "generation": 1, "task_id": "t" * 36,
            "operation_id": "o" * 36, "turn_id": "u" * 36, "request_id": "r" * 225}
    frame = notification_frame(item, ceiling=1024, notification_id="n" * 32)
    notice = json.loads(frame)
    assert len(frame) <= 1024 and notice["event"] == "needs_interaction"
    assert notice["request_read"] == {"tool": "result", "arguments": {
        "task_id": item["task_id"], "request_id": item["request_id"], "offset": 0,
    }}
    assert "hint" not in notice


@pytest.mark.parametrize(("provider", "keys"), [
    ("codex", {"sandbox", "approval_policy"}), ("kimi", {"mode"}), ("dsh", {"mode"}), ("agy", {"mode"}),
])
def test_dispatch_permission_error_gives_a_valid_provider_example(provider, keys):
    args = {"provider": provider, "workspace": ".", "instruction": "offline", "request_key": "case"}
    with pytest.raises(ToolError, match=f"object for {provider}") as error:
        validate("dispatch", args | {"permissions": "read-only"})
    assert error.value.code == "invalid_params" and error.value.details == {"field": "permissions", "reason": "expected_object"}
    example = json.loads(str(error.value).split("e.g. ", 1)[1].removesuffix("."))
    assert example.keys() == keys
    validate("dispatch", args | {"permissions": example})


@pytest.mark.parametrize("event", ["failed", "observation_ended", "start_unconfirmed"])
def test_failure_watch_points_to_the_original_turn(event):
    item = {"event": event, "task_id": "task", "operation_id": "original", "turn_id": "turn"}
    notice = json.loads(notification_frame(item, ceiling=1024, notification_id="notice"))
    assert notice["diagnostics_read"] == {"tool": "result", "arguments": {
        "task_id": "task", "turn_id": "turn", "section": "diagnostics",
    }}
    assert 'section="diagnostics"' in notice["hint"]
    unbound = json.loads(notification_frame(item | {"turn_id": None}, ceiling=1024))
    assert "diagnostics_read" not in unbound
