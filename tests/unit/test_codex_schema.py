"""Boundary samples derived from C's experimental app-server schemas."""

import json
from copy import deepcopy

import pytest

from chancery.native.codex import CodexError
from chancery.native.codex.wire_shape import protected_payload_shape as _protected_payload_shape
from chancery.tasks.codex import CodexDriver, _inbound_evidence


THREAD = {
    "id": "offline-thread", "sessionId": "offline-session", "preview": "", "ephemeral": False,
    "projectId": None, "modelProvider": "offline", "createdAt": 1, "updatedAt": 2,
    "status": {"type": "idle"}, "cwd": "/fixture", "cliVersion": "0.171.0", "source": "cli", "turns": [],
}
TURN = {"id": "offline-turn", "items": [], "status": "completed"}
ITEM = {"id": "offline-item", "type": "agentMessage", "text": "", "phase": None}
CONFIG = {
    "approvalPolicy": {"granular": {"mcp_elicitations": True, "rules": False, "sandbox_approval": False}},
    "approvalsReviewer": "auto_review", "cwd": "/fixture", "model": "", "modelProvider": "offline",
}
SANDBOX = {"type": "externalSandbox", "networkAccess": "restricted"}
SETTINGS = {**CONFIG, "collaborationMode": {"mode": "default", "settings": {"model": ""}},
            "sandboxPolicy": SANDBOX, "effort": None}
TURN_NOTICE = {"threadId": THREAD["id"], "turn": TURN}
ITEM_NOTICE = {"threadId": THREAD["id"], "turnId": TURN["id"], "item": ITEM}
VALID_PAYLOADS = {
    "initialize": {"codexHome": "/fixture", "platformFamily": "", "platformOs": "unix", "userAgent": ""},
    "thread/start": {**CONFIG, "thread": THREAD, "sandbox": SANDBOX, "reasoningEffort": None},
    "thread/read": {"thread": THREAD, "readState": None},
    "thread/resume": {**CONFIG, "thread": THREAD, "sandbox": SANDBOX, "initialTurnsPage": None},
    "thread/turns/list": {"data": [TURN], "nextCursor": "", "backwardsCursor": None},
    "thread/items/list": {"data": [{"item": ITEM, "turnId": TURN["id"], "completedAtMs": None}],
                          "nextCursor": None, "backwardsCursor": ""},
    "turn/start": {"turn": TURN},
    "turn/interrupt": {},
    "thread/started": {"thread": THREAD},
    "thread/status/changed": {"threadId": THREAD["id"], "status": THREAD["status"]},
    "thread/settings/updated": {"threadId": THREAD["id"], "threadSettings": SETTINGS},
    "turn/started": TURN_NOTICE,
    "turn/completed": TURN_NOTICE,
    "item/started": {**ITEM_NOTICE, "startedAtMs": 0},
    "item/completed": {**ITEM_NOTICE, "completedAtMs": 0, "contentTokenCount": None},
}
NOTIFICATIONS = {
    "thread/started", "thread/settings/updated", "thread/status/changed", "turn/started", "turn/completed",
    "item/started", "item/completed",
}
MARKER = "OFFLINE_PRIVATE_SHAPE"
ENVELOPE = {"emittedAtMs": 42, "futureEnvelope": {"documentedExtension": True}}


def evidence(method, payload):
    if method in NOTIFICATIONS:
        field, outer = "params", {"method": method}
    else:
        field, outer = "result", {"id": 7}
    return field, _inbound_evidence(method, ENVELOPE | outer | {field: payload})


@pytest.mark.parametrize("method", VALID_PAYLOADS)
def test_schema_accepts_valid_optional_fields_and_open_envelopes(method):
    payload = deepcopy(VALID_PAYLOADS[method])
    assert _protected_payload_shape(method, payload)
    field, record = evidence(method, payload)
    assert record[field] != {"payloadOmitted": True}
    assert {key: record[key] for key in ENVELOPE} == ENVELOPE


@pytest.mark.parametrize("method", VALID_PAYLOADS)
@pytest.mark.parametrize("malformed", (None, [{MARKER: True}], MARKER), ids=("null", "array", "scalar"))
def test_schema_omits_wrong_payload_type(method, malformed):
    assert not _protected_payload_shape(method, malformed)
    field, record = evidence(method, malformed)
    assert record[field] == {"payloadOmitted": True}
    assert {key: record[key] for key in ENVELOPE} == ENVELOPE
    assert MARKER not in json.dumps(record)


@pytest.mark.parametrize(("method", "path", "invalid"), [
    ("initialize", ("platformOs",), None),
    ("initialize", ("codexHome",), {"private": MARKER}),
    ("thread/start", ("approvalPolicy",), {"granular": {"mcp_elicitations": True}}),
    ("thread/start", ("thread", "historyMode"), None),
    ("thread/read", ("thread", "source"), {"custom": {"private": MARKER}}),
    ("thread/resume", ("sandbox", "networkAccess"), True),
    ("thread/resume", ("thread", "projectId"), [MARKER]),
    ("thread/turns/list", ("data", 0, "status"), {"private": MARKER}),
    ("thread/turns/list", ("nextCursor",), 2),
    ("thread/items/list", ("data", 0, "outputDeferred"), [MARKER]),
    ("thread/items/list", ("data", 0, "item", "text"), None),
    ("thread/items/list", ("data", 0, "item", "phase"), {"private": MARKER}),
    ("thread/started", ("thread", "status"), {"type": "active"}),
    ("thread/started", ("thread", "status"), {"type": "active", "activeFlags": [MARKER]}),
    ("thread/settings/updated", ("threadSettings", "approvalsReviewer"), MARKER),
    ("turn/start", ("turn", "itemsView"), MARKER),
    ("turn/started", ("turn", "completedAt"), True),
    ("turn/completed", ("turn", "error"), {"message": "offline failure", "codexErrorInfo": [MARKER]}),
    ("item/started", ("startedAtMs",), [MARKER]),
    ("item/completed", ("contentTokenCount",), -3),
])
def test_schema_omits_malformed_declared_field_and_payload_extension(method, path, invalid):
    payload = deepcopy(VALID_PAYLOADS[method])
    node = payload
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = invalid
    payload["payloadExtension"] = {"private": MARKER}
    assert not _protected_payload_shape(method, payload)
    field, record = evidence(method, payload)
    assert record[field]["payloadOmitted"] is True
    assert (record[field] == {"payloadOmitted": True}) == (path == ("nextCursor",))
    assert {key: record[key] for key in ENVELOPE} == ENVELOPE
    assert MARKER not in json.dumps(record)


@pytest.mark.parametrize(("method", "required"), [
    ("initialize", "platformFamily"),
    ("thread/start", "modelProvider"),
    ("thread/read", "thread"),
    ("thread/resume", "sandbox"),
    ("thread/turns/list", "data"),
    ("thread/items/list", "data"),
    ("turn/start", "turn"),
    ("thread/started", "thread"),
    ("thread/settings/updated", "threadSettings"),
    ("turn/started", "threadId"),
    ("turn/completed", "turn"),
    ("item/started", "startedAtMs"),
    ("item/completed", "completedAtMs"),
])
def test_schema_omits_payload_missing_required_field(method, required):
    payload = deepcopy(VALID_PAYLOADS[method])
    del payload[required]
    payload["payloadExtension"] = {"private": MARKER}
    assert not _protected_payload_shape(method, payload)
    field, record = evidence(method, payload)
    assert record[field]["payloadOmitted"] is True
    if required in ("thread", "data", "turn", "threadSettings", "threadId"):
        assert record[field] == {"payloadOmitted": True}
    assert MARKER not in json.dumps(record)


def test_schema_open_objects_still_omit_malformed_legacy_retained_fields():
    thread = deepcopy(THREAD)
    thread["model"] = None
    thread["sandbox"] = {"private": MARKER}  # Older envelopes sometimes include config on the thread.
    thread["status"]["activeFlags"] = {"private": MARKER}  # Extra on the idle variant.
    payload = {"thread": thread}
    assert _protected_payload_shape("thread/started", payload)
    field, record = evidence("thread/started", payload)
    safe = record[field]["thread"]
    assert "sandbox" not in safe and safe["payloadOmitted"]
    assert safe["status"] == {"type": "idle", "payloadOmitted": True}
    assert safe["model"] is None
    assert MARKER not in json.dumps(record)


@pytest.mark.parametrize("version", (None, "0.999.0-test"))
def test_thread_shape_accepts_optional_cli_version_metadata(version):
    thread = {key: value for key, value in THREAD.items() if key != "cliVersion"}
    if version is not None:
        thread["cliVersion"] = version
    payload = {"thread": thread}
    assert _protected_payload_shape("thread/started", payload)
    field, record = evidence("thread/started", payload)
    assert record[field]["thread"].get("cliVersion") == version


@pytest.mark.parametrize("version", (None, 1, 17))
@pytest.mark.parametrize(("mode", "field", "value"), (
    ("show", "trustedContacts", "skip"),
    ("hide", "replacement", {"kind": "wellbeingPromptHelpline"}),
    ("block", "reason", {"kind": "protection", "protectionType": "fixture"}),
))
def test_display_metadata_shape_depends_on_the_display_fields(version, mode, field, value):
    display = {"mode": mode, field: value}
    if version is not None:
        display["version"] = version
    moderation = {"moderated": False, "display": display}
    payload = VALID_PAYLOADS["item/completed"] | {"item": ITEM | {"moderation": moderation}}
    assert _protected_payload_shape("item/completed", payload)
    envelope_field, record = evidence("item/completed", payload)
    assert "moderation" not in record[envelope_field]["item"]
    display.pop(field)
    assert not _protected_payload_shape("item/completed", payload)


def test_schema_item_clock_is_checked_and_entry_envelope_fields_are_retained():
    entry = {"item": {**ITEM, "startedAtMs": {"private": MARKER}}, "turnId": TURN["id"],
             "outputDeferred": False, "futureEntryField": {"ordinal": 1}}
    payload = {"data": [entry]}
    assert not _protected_payload_shape("thread/items/list", payload)
    field, record = evidence("thread/items/list", payload)
    expected = {"turnId": TURN["id"], "outputDeferred": False, "payloadOmitted": True}
    assert record[field] == {"data": [expected | {"item": ITEM | {"payloadOmitted": True}}]}
    assert MARKER not in json.dumps(record)
    entry["item"]["startedAtMs"] = None
    assert _protected_payload_shape("thread/items/list", payload)
    field, record = evidence("thread/items/list", payload)
    assert record[field] == {"data": [expected | {"item": ITEM | {"startedAtMs": None}}]}


def test_schema_open_rpc_error_preserves_native_code_and_omits_opaque_fields():
    error = {"code": -32602, "message": "offline refusal", "data": MARKER,
             "codexErrorInfo": {"private": MARKER}, "additionalDetails": {"private": MARKER}}
    frame = {"id": 7, "error": error, **ENVELOPE}
    with pytest.raises(CodexError) as caught:
        CodexDriver._rpc_result("turn/start", frame, {"seq": 1})
    assert (caught.value.origin, caught.value.raw_error) == (
        "native_rpc_error", {"code": -32602, "message": "offline refusal"},
    )
    original = _inbound_evidence("turn/start", frame)
    assert original == frame | {"error": caught.value.raw_error | {"payloadOmitted": True}}
    assert MARKER not in json.dumps(original)


def test_schema_open_native_error_info_still_omits_an_unknown_object():
    error = {"message": "offline failure", "codexErrorInfo": {"nativeExtension": {"private": MARKER}}}
    payload = {**TURN_NOTICE, "turn": {**TURN, "status": "failed", "error": error}}
    assert _protected_payload_shape("turn/completed", payload)
    field, record = evidence("turn/completed", payload)
    assert record[field]["turn"]["error"] == {"message": "offline failure", "payloadOmitted": True}
    assert MARKER not in json.dumps(record)
