"""Replay recorded ACP frames through the live receiver and its committed projection."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from chancery.native import encode
from chancery.permissions.modeb import read_permission
from chancery.state.generation import open_state
from chancery.state.modeb_projection import ModeBProjection
from chancery.state.modeb_store import AdmissionKey, NativeBinding, ReserveRequest
from chancery.state.modeb_usage import ModeBUsage
from chancery.tasks.modeb import ModeBTaskService
from chancery.tasks.modeb_controller import ModeBController

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "native" / "v026-acp"


@pytest.fixture
def ledger(tmp_path):
    with open_state(tmp_path / "state") as store:
        yield store


def project(store, sample, *, skip_usage=False, with_answer=False, transform=None):
    data = json.loads((FIXTURES / f"{sample}.json").read_text(encoding="utf-8"))
    messages = [frame["message"] for frame in data["frames"] if frame["direction"] == "provider_to_client"]
    [prompt] = [frame["message"] for frame in data["frames"] if frame["message"].get("method") == "session/prompt"]
    native_session = prompt["params"]["sessionId"]
    rpc_id = prompt["id"]
    messages = [message for message in messages if message.get("id") == rpc_id or
                message.get("params", {}).get("sessionId") == native_session and
                (message.get("params", {}).get("update", {}).get("sessionUpdate") not in (
                    "config_option_update", "available_commands_update", "agent_thought_chunk"
                ))]
    if skip_usage:
        messages = [{**message, "result": {"stopReason": message["result"]["stopReason"]}}
                    if message.get("id") == rpc_id else message for message in messages]
    if with_answer:
        error = messages[0]
        quoted = json.loads(json.dumps(error))
        quoted["params"]["update"]["content"]["text"] = (
            "Example only: " + error["params"]["update"]["content"]["text"]
        )
        messages[0] = quoted
    if transform is not None:
        messages = transform(messages, native_session, rpc_id)
    key = AdmissionKey(data["provider"], "dispatch", sample, "b" * 64, 2)
    op = store.admission_store.reserve(ReserveRequest(key, "workspace", "project", "prompt")).ref
    service = ModeBTaskService(store, {})
    try:
        with store.leases.try_claim(op.task_id, service.instance_id) as claim:
            with store.leases.try_acquire("task", op.task_id, claim=claim) as lease:
                with store.write(task=op) as tx:
                    owner = tx.claim_owner(op.task_id, 0, lease=lease)
                ctrl = ModeBController(service, op, "workspace", lease, claim, owner)
                native = NativeBinding("home", native_session, ctrl.connection, owner.epoch, 1, rpc_id,
                                       prompt_rpc_id=rpc_id)
                projection = ctrl._bind(op, native, {})
                ctrl.native = SimpleNamespace(adapter=Mock(permission="native"))
                ctrl._acp_rpc = rpc_id
                ctrl._acp_sent = True
                for seq, message in enumerate(messages, 1):
                    ctrl._acp_receive(seq, encode(message), message)
                ref = projection.ref
    finally:
        service.close()
    head = ModeBProjection(store).status(ref.task_id)
    usage = ModeBUsage(store).turn(ref)
    assert head["turn_id"] == ref.turn_id and head["operation_id"] == ref.operation_id
    return head, usage, ref


@pytest.mark.parametrize(("sample", "without_usage", "expected", "settlement", "reason", "quote"), [
    ("agy-endpoint-error", False, "unknown", "pending", "end_turn", False),
    ("agy-endpoint-error", False, "succeeded", "pending", "end_turn", True),
    ("agy-success", True, "succeeded", "pending", "end_turn", False),
    ("agy-success", False, "succeeded", "settled", "end_turn", False),
    ("agy-cancel", False, "failed", "settled", "cancelled", False),
])
def test_agy_native_terminal_is_independent_of_business_and_usage(ledger, sample, without_usage,
                                                               expected, settlement, reason, quote):
    head, usage, ref = project(ledger, sample, skip_usage=without_usage, with_answer=quote)
    assert head["prompt_terminal"] and head["stop_reason"] == reason
    assert head["business_outcome"] == expected
    assert head["final"] == (expected == "succeeded")
    assert usage["state"] == settlement
    assert ledger.admission_store.capacity().active == 0
    if reason == "cancelled":
        assert usage["parts"]["total_tokens"] == 11381
    if without_usage:
        assert not usage["parts"]
    if head["final"]:
        assert ledger.read_answer_page(ref).text


@pytest.mark.parametrize(("case", "state", "reason"), [
    ("split", "unknown", "endpoint_warning_unverified"),
    ("tool", "unknown", "endpoint_warning_unverified"),
    ("other-session", "unknown", "native_final_message_marker_unavailable"),
    ("structured", "failed", "endpoint_unsupported_model"),
    ("unproved-reason", "failed", "native_rpc_error"),
    ("wrong-rpc", "unknown", "native_final_message_marker_unavailable"),
    ("wrong-session", "unknown", "native_final_message_marker_unavailable"),
])
def test_agy_endpoint_rejection_requires_bound_rpc_error(ledger, case, state, reason):
    def transform(messages, session, rpc):
        warning, terminal = messages
        if case == "split":
            content = warning["params"]["update"]["content"]
            text, content["text"] = content["text"], content["text"][:33]
            follow = json.loads(json.dumps(warning))
            follow["params"]["update"]["content"]["text"] = text[33:]
            return [warning, follow, terminal]
        if case == "tool":
            tool = {"method": "session/update", "params": {
                "sessionId": session, "update": {"sessionUpdate": "tool_call", "toolCallId": "sample"},
            }}
            return [tool, warning, terminal]
        if case == "other-session":
            warning["params"]["sessionId"] = "different"
            return [warning, terminal]
        rejection = {"id": rpc, "error": {
            "code": -32603, "message": "Native request rejected",
            "data": {"httpStatus": 404, "message": "Model sample is not supported by any configured account"},
        }}
        if case == "unproved-reason":
            rejection["error"]["reason"] = "endpoint_unsupported_model"
            rejection["error"]["data"]["httpStatus"] = 500
        if case == "wrong-rpc":
            rejection["id"] = str(rpc)
        if case == "wrong-session":
            rejection["error"]["data"]["sessionId"] = "different"
        return [rejection, terminal]

    head, _, _ = project(ledger, "agy-endpoint-error", transform=transform)
    assert head["business_outcome"] == state
    assert head["terminal_basis"].get("reason", head["stop_reason"]) == reason
    assert head["stop_reason"] == ("native_rpc_error" if case in {"structured", "unproved-reason"} else "end_turn")
    assert not head["final"]


def test_agy_partial_usage_is_independent_of_terminal_and_visible_counters(ledger):
    def no_total(messages, _session, rpc):
        for message in messages:
            if message.get("id") == rpc:
                del message["result"]["usage"]["totalTokens"]
        return messages

    head, usage, _ = project(ledger, "agy-cancel", transform=no_total)
    assert head["stop_reason"] == "cancelled"
    assert usage["state"] == "partial"
    assert "total_tokens" not in usage["parts"]
    assert usage["parts"]["reasoning_tokens"] > 0


def test_kimi_late_context_usage_does_not_create_business_success_or_token_settlement(ledger):
    head, usage, _ = project(ledger, "kimi-late-context-usage")
    assert head["prompt_terminal"] and head["stop_reason"] == "end_turn"
    assert usage["state"] == "pending" and not usage["parts"] and not usage["units"]
    assert head["terminal_basis"]["event"] == "session/prompt"


@pytest.mark.parametrize(("sample", "kind", "method"), [
    ("agy-permission", "permission", "session/request_permission"),
    ("agy-form", "question", "elicitation/create"),
])
def test_agy_public_respond_reads_original_request_binding(ledger, sample, kind, method):
    head, _, ref = project(ledger, sample)
    with ledger.read() as db:
        [row] = db.execute("SELECT * FROM interaction WHERE part='request'").fetchall()
        text, review, _, _ = read_permission(db, ledger.store, ref, row["request_id"])
    document = json.loads(text)
    assert document["request"]["method"] == method
    assert document["binding"]["native_request_id"] == "1"
    assert document["request"]["kind"] == kind
    assert review.generation > 0
    assert review.ref == ref and document["binding"]["turn_id"] == head["turn_id"]
