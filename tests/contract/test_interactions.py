from tests.contract.mcp_cases import details
"""Permission and question contracts through MCP and the native stdio peers."""

import json
import subprocess
from copy import deepcopy
from pathlib import Path

import pytest

from fixtures.hosts.interaction_wire import (
    assert_receipt, bash_input, callback, canonical, digest, no_send, original_options,
    permission, prefix, reply, selected, terminal_steps, text_block, until, waiting,
)
from mcp_cases import pages, plan_acp_resume
from peers.control import BINARIES, recording


def _finish(mcp, task_id):
    result = until(lambda: mcp.call("wait", task_id=task_id, seconds=0.25),
                   lambda head: head.get("prompt_terminal") is True, description="native prompt did not end")
    assert result["stop_reason"] == "end_turn", result
    return result


def _respond(mcp, pending, option="approve_once", **overrides):
    arguments = {**pending["permission_review"]["respond_args"], "option_id": option, **overrides}
    return mcp.call("respond", **arguments)


def _callbacks(lab, provider="kimi", *, connection=1):
    return [msg for msg in lab.peers.received(provider, connection=connection)
            if "method" not in msg and "id" in msg]


def _one_reply(lab, expected, provider="kimi"):
    assert _callbacks(lab, provider) == [expected["recv"]]


def _start(lab, frames, *, expected=None, connection=1):
    startup, session = prefix(lab, "kimi", connection=connection)
    frames, request, scope = frames(session)
    if expected:
        frames += [expected, *terminal_steps(session, "approved offline")]
    lab.peers.plan("kimi", startup + frames, connection=connection)
    return request, scope


def _operation(lab, *, command="printf '蓝色'", **permission_kwargs):
    def frames(session):
        args = {"command": command, "cwd": str(lab.workspace)}
        steps = permission(session, args, **permission_kwargs)
        return steps, steps[-1]["send"], {"kind": "execute", **args}
    return frames


def _permission_task(lab, **options):
    mcp = lab.serve_legacy("--kimi-permission-mode", "default", **options)
    task = mcp.dispatch(key="offline-permission", instruction="Inspect the offline permission sample")
    return mcp, task, task["task_id"]


def _raw_pages(mcp, task, pending, *, sha=None, limit=733):
    request_id = pending["request_id"]
    offset = 0
    pieces = []
    while True:
        args = {"task_id": task, "request_id": request_id, "offset": offset, "limit": limit}
        if sha is not None:
            args["snapshot_sha256"] = sha
        page = mcp.call("result", **args)
        if not pieces:
            first = page
        sha = page["snapshot_sha256"] if sha is None else sha
        assert page["snapshot_sha256"] == page["source_snapshot_sha256"] == sha
        assert page["binding"] == first["binding"]
        assert page["snapshot_native_frontier"] == first["snapshot_native_frontier"]
        assert page["offset"] == offset
        assert len(page["text"]) <= limit
        pieces.append(page["text"])
        offset += len(page["text"])
        assert offset <= first["total_characters"] == page["total_characters"]
        if page["eof"]:
            break
        assert page["text"] and page["next_offset"] == offset
    assert page["total_characters"] == sum(map(len, pieces))
    raw = "".join(pieces).encode("utf-8")
    assert digest(raw) == sha
    return first, raw


def _assert_original(data, request, expected_binding, expected_updates):
    binding = data["binding"]
    assert binding == expected_binding and data["representation"] == "raw_updates"
    assert type(binding["native_request_id"]) is type(request["id"])
    assert binding["native_request_id"] == request["id"]
    for key in ("task_id", "operation_id", "turn_id", "session_id", "connection_id", "request_id", "native_request_id"):
        assert data["request"][key] == binding[key]
    assert data["request"]["method"] == request["method"]
    assert data["request"]["kind"] == "permission" and data["request"]["origin"]
    assert data["request"]["params"] == request["params"]
    assert data["request"]["native_record_ref"] == binding["request_native_record_ref"]
    updates = data["updates"]
    assert len(updates) == data["update_count"] == len(expected_updates)
    assert [event["data"] for event in updates] == expected_updates
    previous = 0
    for event in updates:
        for key in ("task_id", "operation_id", "turn_id", "session_id", "connection_id"):
            assert event[key] == binding[key]
        assert event["data"]["toolCallId"] == binding["tool_call_id"] and event["native_record_ref"]
        assert type(event["observed_sequence"]) is int and event["observed_sequence"] > previous
        previous = event["observed_sequence"]
    assert data["first_ref"] == updates[0]["native_record_ref"]
    assert data["last_ref"] == updates[-1]["native_record_ref"]


def _fetch(lab, source, target, *, task, request, sha):
    return lab.cli("permission", "fetch", "--snapshot-file", str(source), "--task-id", task,
                   "--request-id", request, "--expected-source-sha256", sha, "--output", str(target))


def test_ready_permission_one_wait_one_respond_and_exactly_one_native_allow(lab):
    allowed = selected(0, "approve_once")
    request, scope = _start(lab, _operation(lab), expected=allowed)
    mcp, receipt, task = _permission_task(lab)
    head, pending = waiting(mcp, task, "permission")
    review = pending["permission_review"]
    assert review["status"] == "ready" and review["scope"] == scope
    assert review["reason"] is None and review["scope_sha256"] == digest(canonical(scope))
    assert review["options"] == request["params"]["options"]
    native_ref = pending["native_record_ref"]
    binding = review["binding"]
    assert binding["task_id"] == task and binding["operation_id"] == receipt["operation_id"]
    assert binding["turn_id"] == head["turn_id"] and binding["request_id"] == pending["request_id"]
    assert binding["session_id"] == request["params"]["sessionId"]
    assert binding["tool_call_id"] == request["params"]["toolCall"]["toolCallId"]
    assert binding["connection_id"] == details(mcp, task, "resource")["attachment"]["connection_id"]
    assert binding["request_native_record_ref"] == native_ref and native_ref.startswith("receive:")
    assert binding["native_request_id"] == 0 and type(binding["native_request_id"]) is int
    assert review["respond_args"] == {"task_id": task, "request_id": pending["request_id"],
                                      "review_sha256": review["review_sha256"],
                                      "source_snapshot_sha256": review["source_snapshot_sha256"]}
    assert "respond" in review["instruction"]
    first = _respond(mcp, pending)
    assert_receipt(first, head, pending)
    _finish(mcp, task)
    replay = _respond(mcp, pending)
    assert replay["replayed"] is True and replay["action_id"] == first["action_id"]
    _one_reply(lab, allowed)


@pytest.mark.parametrize(("scope_bytes", "review_status"), [
    (12000, "ready"), (12001, "full_read_required"),
])
def test_permission_unicode_scope_boundary_raw_pages_and_reader(lab, scope_bytes, review_status):
    prefix_command = "printf '蓝色🙂e\u0301"
    baselines = {"kind": "execute", "cwd": str(lab.workspace), "command": prefix_command + "'"}
    fill, remainder = divmod(scope_bytes - len(canonical(baselines)), len("界".encode("utf-8")))
    command = prefix_command + "界" * fill + "x" * remainder + "'"
    allowed = selected(0, "approve_once")
    frames = _operation(lab, command=command)
    request, scope = _start(lab, frames, expected=allowed)
    assert len(canonical(scope)) == scope_bytes
    mcp, _, task = _permission_task(lab)
    head, pending = waiting(mcp, task, "permission")
    review = pending["permission_review"]
    assert review["status"] == review_status, review
    assert review["options"] == request["params"]["options"]
    if review_status == "ready":
        assert review["scope"] == scope
    request_id = pending["request_id"]
    ref_response = mcp.call("result", task_id=task, request_id=request_id)
    assert ref_response["source"] == "permission_operation_details"
    assert ref_response["details_status"] and ref_response["readable_detail"]
    ref = ref_response["snapshot_ref"]
    first, raw = _raw_pages(mcp, task, pending, sha=ref["source_snapshot_sha256"])
    assert first["eof"] is False
    assert len(raw) == ref["source_bytes"] and len(raw.decode("utf-8")) == ref["source_characters"]
    assert len(raw) > ref["source_characters"]
    assert "蓝色🙂e\u0301" in raw.decode("utf-8")
    assert ref["update_count"] == 2
    for key, value in first["binding"].items():
        # The reference's documented binding may be nested or carried at its top level.
        assert ref.get("binding", ref)[key] == value
    steps, _, _ = frames(request["params"]["sessionId"])
    _assert_original(json.loads(raw), request, review["binding"],
                     [step["send"]["params"]["update"] for step in steps[:-1]])
    output = lab.workspace / "read permission.json"
    reader = ref["reader"]
    (lab.workspace / "chancery.py").touch()
    run = subprocess.run([*reader["argv"], reader["output_argument"], str(output)], cwd=lab.workspace,
                         env={**lab.env, "PATH": str(lab.directory / "no-reader-bin"), "PYTHONPATH": str(lab.workspace)},
                         encoding="utf-8", capture_output=True, timeout=5, check=False)
    assert run.returncode == 0, run.stderr
    readback = json.loads(run.stdout)
    assert readback == {"ok": True, "task_id": task, "request_id": request_id,
                        "source_snapshot_sha256": digest(raw), "bytes": len(raw), "updates": 2}
    assert output.read_bytes() == raw
    no_send(_respond(mcp, pending, review_sha256="0" * 64), "permission_changed", "permission_review_required")
    if review_status == "full_read_required":
        assert review["source_snapshot_sha256"] == digest(raw)
        assert "source_snapshot_sha256" not in review["respond_args"]
        no_send(_respond(mcp, pending), "permission_review_required")
        no_send(_respond(mcp, pending, source_snapshot_sha256="f" * 64), "permission_changed")
        approve = {"source_snapshot_sha256": digest(raw)}
    else:
        approve = {}
    assert _callbacks(lab) == []
    receipt = _respond(mcp, pending, **approve)
    assert_receipt(receipt, head, pending)
    _finish(mcp, task)
    _one_reply(lab, allowed)


def test_compact_decoder_and_permission_schema_follow_the_same_branch(lab):
    _start(lab, _operation(lab, command="printf '" + "界🙂e\u0301" * 1000 + "'"))
    mcp, _, task = _permission_task(lab)
    _, pending = waiting(mcp, task, "permission")
    request_id = pending["request_id"]
    first, raw = _raw_pages(mcp, task, pending, limit=1000)
    discovery = mcp.request("tools/list")["result"]["tools"]
    schema = next(item["inputSchema"] for item in discovery if item["name"] == "result")
    source = lab.workspace / "transport.json"
    output = lab.workspace / "decoded.json"
    decode = ("permission", "decode", "--input", str(source), "--output", str(output))
    if "permission_format" not in schema["properties"]:
        no_send(mcp.call("result", task_id=task, request_id=request_id, permission_format="compact-v1"),
                "invalid_params")
        source.write_bytes(raw)
        assert lab.cli(*decode).returncode != 0 and not output.exists()
        return

    compact, text = pages(mcp, "result", task_id=task, request_id=request_id,
                          permission_format="compact-v1", limit=127)
    encoded = json.loads(text)
    manifest = encoded["manifest"]
    assert compact["permission_format"] == "compact-v1"
    assert compact["transport_manifest"] == manifest
    assert encoded["format"] == "permission-compact-v1"
    assert manifest["binding"] == first["binding"]
    assert manifest["source_snapshot_sha256"] == compact["source_snapshot_sha256"] == digest(raw)
    assert manifest["decoded_json_sha256"] == digest(raw)
    assert manifest["source_bytes"] == len(raw)
    assert manifest["source_characters"] == len(raw.decode())
    assert manifest["content_encoding"] == "gzip+base64"
    assert manifest["cursor_unit"] == "unicode_code_point"
    source.write_bytes(text.encode("utf-8"))
    verified = lab.cli(*decode, "--expected-binding", json.dumps(first["binding"]),
                       "--expected-snapshot-sha256", compact["snapshot_sha256"],
                       "--expected-source-sha256", digest(raw))
    assert verified.returncode == 0, verified.stderr
    assert output.read_bytes() == raw
    output.unlink()
    for args in [
        ("--expected-binding", json.dumps({**first["binding"], "task_id": "wrong-task"})),
        ("--expected-source-sha256", "0" * 64),
        ("--expected-snapshot-sha256", "0" * 64),
    ]:
        assert lab.cli(*decode, *args).returncode != 0
        assert not output.exists()


def test_late_permission_input_invalidates_scope_and_preserves_fixed_old_read(lab):
    shared_visible_prefix = "printf '" + "a" * 60
    before = shared_visible_prefix + "original'"
    after = shared_visible_prefix + "changed'"
    startup, session = prefix(lab, "kimi")
    steps, request, _ = _operation(lab, command=before)(session)
    changed = bash_input(session, {"command": after, "cwd": str(lab.workspace)})
    denied = selected(0, "reject")
    lab.peers.plan("kimi", [*startup, *steps, {"gate": "late-update"}, changed, denied,
                            *terminal_steps(session, "denied offline")])
    mcp, _, task = _permission_task(lab)
    old_head, old_pending = waiting(mcp, task, "permission")
    old_review = old_pending["permission_review"]
    assert old_review["status"] == "ready" and old_review["scope"]["command"] == before
    first, old_bytes = _raw_pages(mcp, task, old_pending)
    old_sha = first["snapshot_sha256"]
    lab.peers.wait_gate("kimi", "late-update")
    lab.peers.release("kimi", "late-update")
    lab.peers.wait_for("kimi", lambda e: e["event"] == "send" and e.get("message") == changed["send"])
    # Wait for public receive evidence before presenting the now-stale approval.
    # This also works if the update has already been projected by the scheduler.
    observed = until(lambda: mcp.call("status", task_id=task, since_revision=old_head["revision"]),
                     lambda head: bool(head.get("pending_requests")) and
                     head["pending_requests"][0]["permission_review"]["status"] == "review_required",
                     description="late native input did not invalidate the decision")
    assert observed["pending_requests"][0]["request_id"] == old_pending["request_id"]
    no_send(_respond(mcp, old_pending), "permission_changed")
    # The pending projection can invalidate the old approval before publishing a new review.
    refreshed = until(
        lambda: mcp.call("status", task_id=task),
        lambda head: (
            bool(head.get("pending_requests"))
            and head["pending_requests"][0]["source_snapshot_sha256"] != old_sha
            and head["pending_requests"][0]["permission_review"].get("latest_native_frontier") is not None
        ),
        description="updated permission review was not published",
    )
    current = refreshed["pending_requests"][0]
    assert current["request_id"] == old_pending["request_id"]
    new_first_page = until(lambda: mcp.call("result", task_id=task, request_id=current["request_id"], offset=0, limit=1),
                           lambda page: page.get("snapshot_sha256") not in {None, old_sha},
                           description="late input is not on a new permission source snapshot")
    new_page, new_bytes = _raw_pages(mcp, task, current, sha=new_first_page["snapshot_sha256"])
    assert new_page["snapshot_sha256"] != old_sha
    _assert_original(json.loads(new_bytes), request, new_page["binding"],
                     [step["send"]["params"]["update"] for step in [*steps[:-1], changed]])
    document = json.loads(new_bytes)
    assert document["request"]["observed_sequence"] < document["updates"][-1]["observed_sequence"]
    pinned, pinned_bytes = _raw_pages(mcp, task, old_pending, sha=old_sha)
    assert pinned_bytes == old_bytes and pinned["updates_after_snapshot"]
    assert pinned["snapshot_native_frontier"] == first["snapshot_native_frontier"]
    assert pinned["latest_native_frontier"] != first["latest_native_frontier"]
    no_send(mcp.call("respond", task_id=task, request_id=current["request_id"], option_id="approve_once",
                     review_sha256=current["permission_review"]["review_sha256"]), "permission_review_required")
    assert _callbacks(lab) == []
    reply_value = mcp.call("respond", task_id=task, request_id=current["request_id"], option_id="reject",
                           review_sha256=current["review_sha256"],
                           source_snapshot_sha256=current["source_snapshot_sha256"])
    assert_receipt(reply_value, observed, current)
    _finish(mcp, task)
    _one_reply(lab, denied)


@pytest.mark.parametrize("fault", ["duplicate-id", "unknown-kind", "missing-id", "unknown-preview"])
def test_permission_cannot_send_from_invalid_options_or_unverified_preview(lab, fault):
    options = original_options()
    preview = None
    if fault == "duplicate-id":
        options[-1]["optionId"] = options[0]["optionId"]
    elif fault == "unknown-kind":
        options[1]["kind"] = "made_up_policy"
    elif fault == "missing-id":
        options[1].pop("optionId")
    else:
        preview = "A different command from the full native input"
    denied = selected(0, "reject")
    _start(lab, _operation(lab, options=options, preview=preview), expected=denied if preview else None)
    mcp, _, task = _permission_task(lab)
    head, pending = waiting(mcp, task, "permission")
    review = pending["permission_review"]
    assert review["status"] == "review_required"
    args = {"task_id": task, "request_id": pending["request_id"]}
    no_send(mcp.call("respond", **args, option_id="approve_once", review_sha256=review["review_sha256"]),
            "permission_review_required")
    if preview:
        assert _callbacks(lab) == []
        assert_receipt(mcp.call("respond", **args, option_id="reject", review_sha256=review["review_sha256"],
                                source_snapshot_sha256=review["source_snapshot_sha256"]), head, pending)
        _finish(mcp, task)
        _one_reply(lab, denied)
    else:
        no_send(mcp.call("respond", **args, option_id="reject"), "permission_review_required")
        assert _callbacks(lab) == []


def test_permission_request_cannot_cross_task_and_tampered_source_cannot_approve(lab):
    _start(lab, _operation(lab))
    _start(lab, _operation(lab, command="printf 'second'", identity="0", tool="other-tool"), connection=2)
    mcp, _, task = _permission_task(lab)
    _, pending = waiting(mcp, task, "permission")
    other = mcp.dispatch(key="another-permission", instruction="Use a separate native session")["task_id"]
    _, other_pending = waiting(mcp, other, "permission")
    assert other_pending["request_id"] != pending["request_id"]
    mismatch = _respond(mcp, pending, task_id=other)
    no_send(mismatch, "binding_mismatch")
    assert mismatch["task_id"] == other and mismatch["request_id"] == pending["request_id"]
    assert "operation_id" not in mismatch and "turn_id" not in mismatch
    no_send(mcp.call("result", task_id=other, request_id=pending["request_id"], offset=0), "binding_mismatch")
    details = mcp.call("result", task_id=task, request_id=pending["request_id"])
    ref = details["snapshot_ref"]
    source = Path(ref["snapshot_file"])
    if not source.is_absolute():
        source = lab.workspace / source
    source = source.resolve(strict=True)
    assert source.is_relative_to(lab.root.resolve()), source
    source.write_bytes(b"{}\n")
    no_send(mcp.call("result", task_id=task, request_id=pending["request_id"], offset=0,
                     snapshot_sha256=ref["source_snapshot_sha256"]), "source_unavailable", "snapshot_changed")
    no_send(_respond(mcp, pending), "binding_mismatch", "source_unavailable")
    output = lab.workspace / "tampered.json"
    failed = _fetch(lab, source, output, task=task, request=pending["request_id"], sha=ref["source_snapshot_sha256"])
    assert failed.returncode != 0 and failed.stderr and not output.exists()
    assert _callbacks(lab) == _callbacks(lab, connection=2) == []


def _private_original():
    ids = {"task_id": "task-reader", "operation_id": "operation-reader", "turn_id": "turn-reader",
           "connection_id": "connection-reader", "session_id": "session-reader"}
    binding = {**ids, "tool_call_id": "tool-reader", "request_id": "permission-reader",
               "native_request_id": 0, "request_native_record_ref": "native-3"}
    native = {"sessionId": binding["session_id"], "toolCall": {"title": "Bash", "toolCallId": binding["tool_call_id"]},
              "options": original_options()}
    request = {**ids, "kind": "permission", "method": "session/request_permission", "origin": "native_callback",
               "request_id": binding["request_id"], "native_request_id": 0, "native_record_ref": "native-3",
               "observed_sequence": 3, "params": native}
    updates = [{**ids, "observed_sequence": i, "native_record_ref": f"native-{i}",
                "data": {"sessionUpdate": "tool_call_update", "toolCallId": binding["tool_call_id"],
                         "content": text_block("蓝色🙂")}} for i in (2, 4)]
    return {"representation": "raw_updates", "binding": binding, "request": request, "updates": updates,
            "update_count": 2, "first_ref": "native-2", "last_ref": "native-4"}


@pytest.mark.parametrize("fault", [None, "wrong-task-arg", "wrong-request-arg", "missing-binding", "wrong-connection",
    "typed-id", "bool-id", "wrong-tool", "wrong-session", "wrong-reference", "wrong-order", "missing-update",
    "bad-count-type", "bad-ended-reference", "bad-sha", "truncated", "bad-utf8", "world-readable", "symlink"])
def test_permission_fetch_requires_exact_private_source_and_bound_ordered_document(lab, fault):
    help_text = lab.cli("permission", "fetch", "--help")
    assert help_text.returncode == 0 and "--expected-source-sha256" in help_text.stdout, help_text.stderr
    document = _private_original()
    binding = deepcopy(document["binding"])
    if fault == "missing-binding":
        document["binding"].pop("connection_id")
    elif fault == "wrong-connection":
        document["updates"][1]["connection_id"] = "wrong-connection"
    elif fault == "typed-id":
        document["request"]["native_request_id"] = "0"
    elif fault == "bool-id":
        document["request"]["native_request_id"] = document["binding"]["native_request_id"] = False
    elif fault == "wrong-tool":
        document["updates"][0]["data"]["toolCallId"] = "wrong-tool"
    elif fault == "wrong-session":
        document["request"]["params"]["sessionId"] = "other-session"
    elif fault == "wrong-reference":
        document["request"]["native_record_ref"] = "unbound-ref"
    elif fault == "wrong-order":
        document["updates"].reverse()
        document["first_ref"], document["last_ref"] = document["last_ref"], document["first_ref"]
    elif fault == "missing-update":
        document["updates"].pop()
    elif fault == "bad-count-type":
        document["update_count"] = "2"
    elif fault == "bad-ended-reference":
        document["last_ref"] = "unbound-ref"
    raw = canonical(document) + b"\n"
    if fault == "truncated":
        raw = raw[:len(raw) // 2]
    elif fault == "bad-utf8":
        raw = raw.replace("蓝".encode(), b"\xff", 1)
    source = lab.workspace / "private.json"
    source.write_bytes(raw)
    source.chmod(0o644 if fault == "world-readable" else 0o600)
    if fault == "symlink":
        link = lab.workspace / "link.json"
        link.symlink_to(source.name)
        source = link
    output = lab.workspace / "exported.json"
    # Recompute the digest of malformed bytes so structure cases cannot pass by rejecting an old hash.
    result = _fetch(lab, source, output,
                    task="other" if fault == "wrong-task-arg" else binding["task_id"],
                    request="other" if fault == "wrong-request-arg" else binding["request_id"],
                    sha="0" * 64 if fault == "bad-sha" else digest(raw))
    if fault is None:
        assert result.returncode == 0, result.stderr
        assert output.read_bytes() == raw
        assert json.loads(result.stdout)["updates"] == 2
    else:
        assert result.returncode != 0 and result.stderr, result.stdout
        assert not output.exists()


@pytest.mark.parametrize("action", ["accept", "decline", "cancel"])
def test_kimi_form_schema_and_typed_native_identity_then_option_question(lab, action):
    startup, session = prefix(lab, "kimi")
    message = "请选择颜色。"
    schema = {"type": "object", "properties": {"choice": {"type": "string", "enum": ["blue", "green"]}},
              "required": ["choice"], "additionalProperties": False}
    form = callback(0, "elicitation/create", session, toolCallId="form-tool", mode="form", message=message,
                    requestedSchema=schema)
    content = {"choice": "blue"}
    form_reply = reply(0, action=action, **({"content": content} if action == "accept" else {}))
    tool = {"toolCallId": "option-tool", "title": "AskUserQuestion", "content": text_block("选择蓝色还是绿色。")}
    options = [{"optionId": "option-blue", "kind": "allow_once", "name": "蓝色"},
               {"optionId": "option-green", "kind": "allow_once", "name": "绿色"}]
    fallback = callback("0", "session/request_permission", session, toolCall=tool, options=options)
    choice_reply = selected("0", "option-green")
    lab.peers.plan("kimi", [*startup, form, form_reply, {"gate": "option"}, fallback, choice_reply,
                            *terminal_steps(session, "green")])
    mcp, _, task = _permission_task(lab)
    head, first = waiting(mcp, task, "question")
    assert first["method"] == "elicitation/create" and first["params"] == form["send"]["params"]
    first_ref = {"task_id": task, "request_id": first["request_id"]}
    for invalid in ({}, {"content": {"choice": 1}}, {"content": {"choice": "red"}},
                    {"content": {"choice": "blue", "extra": True}}, {"action": "cancel", "content": content},
                    {"content": content, "option_id": "option-blue"},
                    {"content": content, "review_sha256": "1" * 64}):
        no_send(mcp.call("respond", **first_ref, **invalid), "invalid_params")
    assert _callbacks(lab) == []
    # An omitted action is the contracted default accept.
    arguments = {"content": content} if action == "accept" else {"action": action}
    first_receipt = mcp.call("respond", **first_ref, **arguments)
    assert_receipt(first_receipt, head, first)
    lab.peers.wait_gate("kimi", "option")
    lab.peers.release("kimi", "option")
    later, second = waiting(mcp, task, "question")
    assert later["operation_id"] == head["operation_id"] and later["turn_id"] == head["turn_id"]
    assert second["request_id"] != first["request_id"] and second["method"] == "session/request_permission"
    assert second["params"]["toolCall"] == tool and second["params"]["options"] == options
    assert "permission_review" not in second
    second_ref = {"task_id": task, "request_id": second["request_id"]}
    no_send(mcp.call("respond", **second_ref, option_id="blue"), "invalid_params", "permission_review_required")
    no_send(mcp.call("respond", **second_ref, option_id="option-green", review_sha256="1" * 64), "invalid_params")
    second_receipt = mcp.call("respond", **second_ref, option_id="option-green", action="accept")
    assert_receipt(second_receipt, later, second)
    _finish(mcp, task)
    assert _callbacks(lab) == [form_reply["recv"], choice_reply["recv"]]
    assert [type(value["id"]) for value in _callbacks(lab)] == [int, str]


@pytest.mark.parametrize(("policy", "bad_options"), [
    ("auto-approve", None), ("reject", None), ("auto-approve", "missing"), ("reject", "ambiguous"),
])
def test_dsh_single_native_choice_and_business_question_in_answer(lab, policy, bad_options):
    startup, session = prefix(lab, "dsh")
    options = [{"optionId": "reject-once-exact", "kind": "reject_once", "name": "Decline"},
               {"optionId": "allow-always", "kind": "allow_always", "name": "Always accept"},
               {"optionId": "allow-once-exact", "kind": "allow_once", "name": "Permit once"}]
    if bad_options == "missing":
        options.pop()
    elif bad_options == "ambiguous":
        options.append({"optionId": "reject-once-other", "kind": "reject_once", "name": "Another decline"})
    request = callback("policy", "session/request_permission", session,
                       toolCall={"toolCallId": "inspect", "title": "Inspect test data",
                                 "rawInput": {"path": "test-data"}}, options=options)
    selected_id = "allow-once-exact" if policy == "auto-approve" else "reject-once-exact"
    expected = reply("policy", outcome={"outcome": "cancelled"}) if bad_options else selected("policy", selected_id)
    frames = [*startup, request, expected]
    question = "Which color do you choose?"
    if bad_options is None:
        frames += terminal_steps(session, question)
        continuation = {"recv": {"method": "session/prompt", "params": {"sessionId": session,
                        "prompt": [{"type": "text", "text": "Blue."}]}}, "capture_id": "continued"}
        answered = terminal_steps(session, "You chose blue.", binding="continued")
        plan_acp_resume(lab, "dsh", session, [continuation, *answered])
    lab.peers.plan("dsh", frames)
    mcp = lab.serve_legacy("--dsh-permission-policy", policy)
    initial = mcp.dispatch("dsh", key="dsh-policy", instruction="Return an offline business question")
    task = initial["task_id"]
    lab.peers.wait_for("dsh", lambda record: record["event"] == "recv" and record["message"] == expected["recv"])
    _one_reply(lab, expected, "dsh")
    if bad_options:
        head = until(lambda: mcp.call("status", task_id=task),
                     lambda status: status.get("state") in {"failed", "interrupted", "unknown"},
                     description="no observation of DSH policy failure")
        assert not head["pending_requests"]
        assert mcp.call("result", task_id=task, section="diagnostics")["text"]
        return
    head = _finish(mcp, task)
    assert head["state"] == "completed" and not head["pending_requests"]
    answer = mcp.call("result", task_id=task)
    assert answer["text"] == question
    no_send(mcp.call("respond", task_id=task, request_id="policy", option_id=selected_id), "unsupported_provider")
    next_receipt = mcp.call("followup", task_id=task, instruction="Blue.", request_key="answer-dsh-question")
    assert next_receipt["operation_id"] != initial["operation_id"]
    _finish(mcp, task)
    assert mcp.call("result", task_id=task)["text"] == "You chose blue."
    assert mcp.call("result", task_id=task, turn_id=head["turn_id"])["text"] == question
    assert len(lab.peers.received("dsh", method="session/new")) == 1
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1
    assert len(lab.peers.received("dsh", connection=2, method="session/prompt")) == 1


def test_offline_permission_peer_keeps_callback_and_prompt_with_same_native_id_separate(lab):
    startup, session = prefix(lab, "kimi")
    frames = permission(session, {"command": "printf '蓝色🙂'", "cwd": str(lab.workspace)})
    approved = selected(0, "approve_once")
    lab.peers.plan("kimi", [*startup, *frames, approved, *terminal_steps(session, "fixture answer")])
    requests = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1}},
        {"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": str(lab.workspace.resolve()), "mcpServers": []}},
        {"jsonrpc": "2.0", "id": 0, "method": "session/prompt", "params": {"sessionId": session,
         "prompt": [{"type": "text", "text": "Offline probe"}]}},
        approved["recv"],
    ]
    probe = subprocess.run([BINARIES["kimi"], "acp"], env=lab.env, cwd=lab.workspace, encoding="utf-8",
                           input="".join(json.dumps(msg) + "\n" for msg in requests),
                           capture_output=True, timeout=3, check=False)
    assert probe.returncode == 0, probe.stderr
    messages = list(map(json.loads, probe.stdout.splitlines()))
    assert messages[2:5] == [frame["send"] for frame in frames]
    assert messages[-1] == {"jsonrpc": "2.0", "id": 0, "result": {"stopReason": "end_turn"}}
    _one_reply(lab, approved)


def test_kimi_recorded_one_of_form_validates_exact_native_choice(lab):
    startup, session = prefix(lab, "kimi")
    native = recording("kimi-question")
    recorded = next(frame["message"] for frame in native["frames"] if frame["message"].get("method") == "elicitation/create")
    recorded["params"]["sessionId"] = session
    schema = recorded["params"]["requestedSchema"]
    key, = schema["required"]
    choices = schema["properties"][key]["oneOf"]
    content = {key: choices[0]["const"]}
    success = reply(recorded["id"], action="accept", content=content)
    lab.peers.plan("kimi", [*startup, {"send": recorded}, success, *terminal_steps(session, "selected native choice")])
    mcp, _, task = _permission_task(lab)
    head, question = waiting(mcp, task, "question")
    assert question["params"] == recorded["params"]
    args = {"task_id": task, "request_id": question["request_id"]}
    no_send(mcp.call("respond", **args, content={key: choices[0]["const"].lower()}), "invalid_params")
    assert _callbacks(lab) == []
    assert_receipt(mcp.call("respond", **args, content=content), head, question)
    _finish(mcp, task)
    _one_reply(lab, success)


def test_kimi_split_utf16_preview_uses_complete_utf8_scope_and_raw_reader(lab):
    leading = "printf '" + "x" * (49 - len("printf '"))
    command = leading + "🙂蓝色'"
    preview = (command.encode("utf-16-le")[:100]).decode("utf-16-le", "surrogatepass") + "…"
    assert 0xD800 <= ord(preview[-2]) <= 0xDBFF
    startup, session = prefix(lab, "kimi")
    steps, request, scope = _operation(lab, command=command, preview=preview)(session)
    # The native wire may contain this escaped half-surrogate. The raw snapshot
    # remains valid UTF-8 and the review uses the full decoded native arguments.
    steps[-1] = {"raw": json.dumps(request, ensure_ascii=True) + "\n"}
    allow = selected(0, "approve_once")
    lab.peers.plan("kimi", [*startup, *steps, allow, *terminal_steps(session, "Unicode scope approved")])
    mcp, _, task = _permission_task(lab)
    head, pending = waiting(mcp, task, "permission")
    review = pending["permission_review"]
    assert review["status"] == "ready" and review["scope"] == scope
    first, raw = _raw_pages(mcp, task, pending)
    assert json.loads(raw)["request"]["params"] == request["params"]
    assert b"\\ud83d" in raw.lower()
    ref = mcp.call("result", task_id=task, request_id=pending["request_id"])["snapshot_ref"]
    target = lab.workspace / "unicode-original.json"
    exported = _fetch(lab, ref["snapshot_file"], target, task=task, request=pending["request_id"],
                      sha=first["source_snapshot_sha256"])
    assert exported.returncode == 0, exported.stderr
    assert target.read_bytes() == raw
    assert_receipt(_respond(mcp, pending), head, pending)
    _finish(mcp, task)
    _one_reply(lab, allow)
