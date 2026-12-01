"""Native callback identity, scope, and safe handling through Codex MCP stdio."""

from copy import deepcopy
import hashlib
import json
from pathlib import Path
from uuid import uuid4

import pytest

from chancery.common import fingerprint
from tests.contract.mcp_cases import accepted, codex_evidence_rows, db_read, details, eventually, pages, ref, refused, retired
from peers.codex_frames import (
    THREAD_ID, TURN_ID, callback_step, frame, history_steps, initialize_steps, plan_codex_resume, resolved_step,
    resume_steps, terminal_turn, turn_steps, user_item,
)
from tests.contract.v024_cases import business_frames, connect, leave_original_process_unverified, wait_original
from tests.contract.v024_codex_cases import (
    SECOND_TURN, active_turn, begin_codex, clean_codex_ledgers, codex_answer, codex_head, final_turn,
    native_calls, native_responses, observe_codex_history, opening,
)
from tests.contract.v024_faults import NativeTrace


pytestmark = pytest.mark.v024("a")


CALLBACKS = {
    "command": ("command-request", "command-accept", "command-item-started"),
    "file": ("file-request", "file-accept", "file-item-started"),
    "permissions": ("permissions-request", "permissions-accept", None),
    "question": ("question-request", "question-answer", None),
    "nonblocking": ("question-nonblocking-request", "question-answer", None),
    "form": ("mcp-form-request", "mcp-form-answer", None),
    "admission": ("mcp-admission-request", "mcp-admission-accept", None),
}
DISCONNECT_CASES = {
    "command": ("command-original", "command-accept", None),
    "file": ("file-original", "file-decline", "file-original-item"),
    "permissions": ("permissions-original", "permissions-reconnect-answer", None),
    "question": ("question-original", "question-reconnect-answer", None),
    "form": ("mcp-original", "mcp-reconnect-answer", None),
}
WAIT_WITNESS = Path(__file__).resolve().parents[1] / "fixtures" / "v024_codex_callback_wait"


def callbacks(lab, kind, *, rpc_id=0):
    name, answer, item = CALLBACKS[kind]
    steps = [callback_step(item, workspace=lab.workspace)] if item else []
    steps.append(callback_step(name, workspace=lab.workspace, rpc_id=rpc_id))
    return steps, frame(answer, workspace=lab.workspace)["result"]


def pending_callback(mcp, receipt, method, *, excluding=()):
    def matching(head):
        return [row for row in head.get("pending_requests", ()) if
                row["method"] == method and row["request_id"] not in excluding]

    head = codex_head(mcp, receipt, matching, wait=True)
    [entry] = matching(head)
    assert entry["native_record_ref"] and entry["generation"] is not None
    return head, entry


def reply_args(entry, receipt, kind, native_answer):
    base = {"task_id": receipt["task_id"], "request_id": entry["request_id"]}
    if entry["kind"] == "permission":
        base["review_sha256"] = entry["review_sha256"]
    if kind == "command":
        [option] = [opt for opt in entry["options"] if opt["decision"] == native_answer["decision"]]
        base["option_id"] = option["option_id"]
        return base
    if kind == "file":
        action = native_answer["decision"]
        content = {}
    elif kind == "permissions":
        permissions = native_answer["permissions"]
        action = "accept" if permissions else "decline"
        content = {"permissions": permissions}
    elif kind in ("question", "nonblocking"):
        action, content = "accept", {"answers": native_answer["answers"]}
    else:
        action, content = native_answer["action"], native_answer.get("content", {})
    return base | {"action": action} | ({"content": content} if action == "accept" else {})


def verify_wire_reply(lab, rpc_id, native_answer, *, connection=1):
    matches = [
        row for row in native_responses(lab, connection=connection)
        if type(row["id"]) is type(rpc_id) and row["id"] == rpc_id
    ]
    [reply] = matches
    assert "error" not in reply and reply["result"] == native_answer, reply


def codex_record(lab, task, record_ref):
    [row] = codex_evidence_rows(lab, "task_id=? AND event_id=? AND kind='native_record'",
                                (task, record_ref["event_id"]))
    payload, connection, epoch, op, turn, action, attempt = (row[key] for key in (
        "payload", "connection_id", "owner_epoch", "operation_id", "turn_id", "action_id", "attempt_no",
    ))
    assert record_ref["source"] == "codex_app_server"
    assert len(payload) == record_ref["byte_length"]
    assert hashlib.sha256(payload).hexdigest() == record_ref["sha256"]
    original = json.loads(payload)
    assert original["task_id"] == task and original["connection_id"] == connection
    assert original["owner_epoch"] == epoch and epoch is not None
    assert (original["operation_id"], original["turn_id"]) == (op, turn)
    assert (original["action_id"], original["attempt_no"]) == (action, attempt)
    return original


def assert_callback_evidence(lab, mcp, head, entry, steps):
    inbound = steps[-1]["send"]
    params = inbound["params"]
    assert entry["params"] == params
    request = entry["request"]
    original = codex_record(lab, head["task_id"], entry["native_record_ref"])
    assert original["direction"] == "in" and original["method"] == inbound["method"]
    assert original["frame"] == {key: inbound[key] for key in ("id", "method", "params")}
    assert type(original["frame"]["id"]) is type(inbound["id"])
    assert original["operation_id"] == head["operation_id"] and original["turn_id"] == head["turn_id"]
    assert original["thread_id"] == params["threadId"] and original["native_turn_id"] == params["turnId"]
    assert request == {
        "connection_id": original["connection_id"], "owner_epoch": original["owner_epoch"],
        "thread_id": params["threadId"], "native_turn_id": params["turnId"],
        "rpc_id": inbound["id"], "method": inbound["method"], "item_id": params.get("itemId"),
        "approval_id": params.get("approvalId"), "server_name": params.get("serverName"),
    }
    assert type(request["rpc_id"]) is type(inbound["id"])
    arguments = {"task_id": head["task_id"], "request_id": entry["request_id"]}
    link = mcp.call("result", **arguments)
    assert ref(link) == ref(head) and link["readable_detail"] is True
    assert link["snapshot_ref"]["native_record_ref"] == entry["native_record_ref"]
    page, text = pages(mcp, "result", **arguments)
    assert ref(page) == ref(head) and page["snapshot_sha256"] == link["snapshot_ref"]["sha256"]
    fields = ("acceptance", "write_status", "native_prompt_send_unknown")
    for response in (link, page):
        assert {key: response[key] for key in fields} == {key: head[key] for key in fields}
    if inbound["method"] == "item/commandExecution/requestApproval":
        first = mcp.call("result", offset=0, limit=32, **arguments)
        assert not first["eof"]
        paging = {"offset": first["next_offset"], "limit": 32, **arguments}
        later = mcp.call("result", snapshot_sha256=first["snapshot_sha256"], **paging)
        assert ref(later) == ref(head)
        assert later["text"] == text[later["offset"]:later["next_offset"]]
        for response in (first, later):
            assert {key: response[key] for key in fields} == {key: head[key] for key in fields}
        refused(mcp.call("result", snapshot_sha256="0" * 64, **paging), "snapshot_changed")
    scope = json.loads(text)
    assert scope["request"] == request and scope["params"] == params
    assert scope["native_record_ref"] == entry["native_record_ref"]
    assert scope["review_sha256"] == entry["review_sha256"] == scope["scope_sha256"]
    assert len(scope["scope_sha256"]) == 64
    assert scope["options"] == entry["options"]
    if inbound["method"] == "item/fileChange/requestApproval":
        item = steps[0]["send"]["params"]["item"]
        assert item["id"] == params["itemId"]
        assert entry["file_changes"] == scope["file_changes"] == item["changes"]
        saved_item = codex_record(lab, head["task_id"], scope["scope_native_record_ref"])
        assert saved_item["direction"] == "in" and saved_item["method"] == "item/started"
        assert ref(saved_item) == ref(head)
        assert saved_item["frame"]["params"]["item"]["id"] == params["itemId"]
        assert saved_item["frame"]["params"]["item"]["changes"] == item["changes"]
    else:
        assert scope["scope_native_record_ref"] == entry["native_record_ref"]


def assert_callback_arrivals(lab, head, entry, inbound, *, deferred, count=1):
    task, method = head["task_id"], inbound["method"]
    request = entry["request"]
    wire = [event["message"] for event in lab.peers.events("codex")
            if event["event"] == "send" and event["message"].get("method") == method]
    assert wire == [inbound] * count
    receipts, copies = [], []
    for event_id, payload, size, digest in db_read(lab, """
        SELECT event_id,payload,bytes,sha256 FROM codex_evidence
        WHERE task_id=? AND connection_id=? AND kind='native_record'
          AND json_extract(payload,'$.direction')='in' AND json_extract(payload,'$.method')=?
        ORDER BY event_id
    """, (task, request["connection_id"], method)):
        assert (len(payload), hashlib.sha256(payload).hexdigest()) == (size, digest)
        reference = {"source": "codex_app_server", "event_id": event_id, "byte_length": size, "sha256": digest}
        record = codex_record(lab, task, reference)
        (copies if "capture_native_record_ref" in record else receipts).append((reference, record))

    assert len(receipts) == len(wire)
    assert len(copies) == (len(wire) if deferred else 0)
    sequences = [record["receive_seq"] for _, record in receipts]
    assert all(type(seq) is int and seq > 0 for seq in sequences)
    assert sequences == sorted(set(sequences))
    for (_, arrival), native in zip(receipts, wire, strict=True):
        assert (arrival["connection_id"], arrival["owner_epoch"]) == (request["connection_id"], request["owner_epoch"])
        assert arrival["thread_id"] == native["params"]["threadId"]
        assert arrival["frame"]["method"] == native["method"]
        assert (type(arrival["frame"]["id"]), arrival["frame"]["id"]) == (type(native["id"]), native["id"])
        for key in ("threadId", "turnId"):
            assert arrival["frame"]["params"][key] == native["params"][key]
        if deferred:
            assert arrival["frame"]["params"]["payloadOmitted"] is True
        else:
            assert arrival["frame"] == native
            assert ref(arrival) == ref(head) and arrival["native_turn_id"] == native["params"]["turnId"]

    for (reference, proof), (capture, arrival), native in zip(copies, receipts if deferred else (),
                                                            wire if deferred else (), strict=True):
        assert proof["capture_native_record_ref"] == capture and capture["event_id"] < reference["event_id"]
        assert "receive_seq" not in proof and "pending_frame_sha256" not in proof
        assert (proof["task_id"], proof["connection_id"], proof["owner_epoch"]) == (
            arrival["task_id"], arrival["connection_id"], arrival["owner_epoch"],
        )
        assert ref(proof) == ref(head) and proof["frame"] == native
        assert (type(proof["frame"]["id"]), proof["frame"]["id"]) == (type(native["id"]), native["id"])
        assert (proof["thread_id"], proof["native_turn_id"]) == (native["params"]["threadId"], native["params"]["turnId"])
        assert arrival["pending_frame_sha256"] == fingerprint(proof["frame"])
    assert entry["native_record_ref"] == (copies if deferred else receipts)[0][0]


def receive_no_reply_at_gate(lab, name, *, connection=1):
    lab.peers.release("codex", name, connection=connection)
    fence = lab.peers.wait_for("codex", lambda row: row["event"] == "gate_open" and row["gate"] == name,
                               connection=connection)
    assert fence["pending_frames"] == fence["pending_bytes"] == 0, fence


def assert_no_partial_reply(lab, *, connections=(1,)):
    for connection in connections:
        assert not [event for event in lab.peers.events("codex", connection=connection)
                    if event["event"] == "recv_raw" or event.get("pending_bytes", 0)]


def reply_action(mcp, task, request_id):
    [action] = [row for row in details(mcp, task, "actions")["actions"]
                if row["kind"] == "reply" and row["request_id"] == request_id]
    return action


def assert_absent_from_product_state(lab, mcp, marker):
    encoded = marker.encode("utf-8")
    # The offline peer records wire traffic separately, outside the product state.
    for path in [mcp.stderr, *lab.root.rglob("*")]:
        if not path.is_symlink() and path.is_file():
            assert encoded not in path.read_bytes(), path.relative_to(lab.directory)


@pytest.mark.parametrize("kind, variant", [
    *[(kind, "default") for kind in CALLBACKS],
    ("file", "decline"), ("permissions", "decline"), ("question", "skip"), ("question", "secret"),
])
def test_callback_round_trip_uses_original_binding_and_scope(lab, kind, variant):
    rpc_id = 0
    callbacks_steps, expected = callbacks(lab, kind, rpc_id=rpc_id)
    inbound = callbacks_steps[-1]["send"]
    params = inbound["params"]
    secret = None
    if variant == "decline":
        expected = frame(f"{kind}-decline", workspace=lab.workspace)["result"]
    if kind == "permissions" and variant != "decline":
        # Add a second path locally to the original permissions.jsonl:58 profile.
        filesystem = params["permissions"]["fileSystem"]
        second = str(lab.workspace / "second-requested-path")
        filesystem["write"].append(second)
        filesystem["entries"].append({"path": {"type": "path", "path": second}, "access": "write"})
        assert expected["permissions"] != params["permissions"]
        callbacks_steps[-1]["fault"] = "two-permission-paths"
    if kind == "nonblocking" or variant == "skip":
        expected = frame("question-reconnect-answer")["result"]  # Empty answers, also recorded in questions.jsonl:63.
    if variant == "secret":
        # ToolRequestUserInputQuestion defines isSecret. This value and question are synthetic.
        secret = "offline-secret-" + uuid4().hex
        question = deepcopy(params["questions"][0])
        question.update(id="secret", isSecret=True, options=None)
        params["questions"].append(question)
        expected["answers"]["secret"] = {"answers": [secret]}
        callbacks_steps[-1]["fault"] = "secret-question"
    gate = {"gate": "before-response-resolution"}
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *callbacks_steps,
        {"gate": "before-valid-answer"},
        {"recv": {"id": rpc_id, "result": expected}}, gate, resolved_step(rpc_id),
        *final_turn(lab, text=f"{kind} original turn continued"),
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    head, entry = pending_callback(mcp, receipt, inbound["method"])
    assert_callback_evidence(lab, mcp, head, entry, callbacks_steps)
    assert_callback_arrivals(lab, head, entry, inbound, deferred=False)
    arguments = reply_args(entry, receipt, kind, expected)

    if kind == "command":
        options = entry["options"]
        assert [option["decision"] for option in options] == params["availableDecisions"]
        assert [option["scope"] for option in options] == ["once", "execpolicy_amendment", "cancel"]
        assert all(option["respondable"] is True for option in options)
        for absent in ("decline", "acceptForSession"):
            refused(mcp.call("respond", **(arguments | {"option_id": absent})), "invalid_params")
        broadened = {"content": {"command": "synthetic-different-command", "cwd": str(lab.workspace.parent)}}
        refused(mcp.call("respond", **(arguments | broadened)), "invalid_params")
        refused(mcp.call("respond", **(arguments | {"review_sha256": "0" * 64})), "permission_changed")
    if kind == "file" and variant != "decline":
        changed_scope = {"content": {"grantRoot": str(lab.workspace.parent)}}
        refused(mcp.call("respond", **(arguments | changed_scope)), "invalid_params")
    if kind == "permissions":
        too_wide = {"action": "accept", "content": {"permissions": {"network": {"enabled": True}}}}
        refused(mcp.call("respond", **(arguments | too_wide)), "invalid_params")
        outside = {"write": [str(lab.workspace / "not-requested")]}
        too_wide = {"action": "accept", "content": {"permissions": {"fileSystem": outside}}}
        refused(mcp.call("respond", **(arguments | too_wide)), "invalid_params")
        if variant != "decline":
            session = {"content": {"permissions": expected["permissions"], "scope": "session"}}
            refused(mcp.call("respond", **(arguments | session)), "invalid_params")
    if kind in ("question", "nonblocking"):
        assert entry["blocking"] is params["isBlocking"]
    if kind == "nonblocking":
        assert head["state"] == "running"
    if kind in ("file", "permissions", "form", "admission"):
        assert entry["options"] == []

    receive_no_reply_at_gate(lab, "before-valid-answer")
    rpc = mcp.begin_call("respond", **arguments)
    lab.peers.wait_gate("codex", "before-response-resolution")
    verify_wire_reply(lab, rpc_id, expected)
    answer = mcp.receive_call(rpc)
    assert "code" not in answer and answer["action_id"]
    assert ref(answer) == ref(head)
    action = reply_action(mcp, receipt["task_id"], entry["request_id"])
    assert action["action_id"] == answer["action_id"] and action["write_status"] == "written"
    assert action["native_receipt"] is None
    outgoing = codex_record(lab, receipt["task_id"], action["evidence"]["write_ref"])
    retained_result = deepcopy(expected)
    if secret:
        retained_result["answers"]["secret"] = {"redacted": True}
        assert secret not in json.dumps((entry, action, answer))
    assert outgoing["frame"] == {"id": rpc_id, "result": retained_result}
    assert outgoing["direction"] == "out" and outgoing["method"] == inbound["method"]
    assert outgoing["action_id"] == action["action_id"] and ref(outgoing) == ref(head)
    assert mcp.call("status", task_id=receipt["task_id"])["prompt_terminal"] is False
    lab.peers.release("codex", "before-response-resolution")
    terminal = codex_answer(mcp, receipt, f"{kind} original turn continued")
    assert terminal["turn_id"] == head["turn_id"]
    assert terminal["pending_requests"] == []
    assert mcp.close() == 0
    assert native_responses(lab) == [{"id": rpc_id, "result": expected}]
    assert_no_partial_reply(lab)
    if secret:
        assert_absent_from_product_state(lab, mcp, secret)
    clean_codex_ledgers(lab, connections=(1,))


def test_file_reply_refuses_changed_native_scope_after_review(lab):
    steps, expected = callbacks(lab, "file")
    callback = steps[-1]["send"]
    # Reuse the original item/started shape (file_changes.jsonl:53) with the same
    # binding and a different scope, as a local test of the first-byte guard.
    changed = deepcopy(steps[0])
    changed["fault"] = "changed-reviewed-file-scope"
    item = changed["send"]["params"]["item"]
    item["changes"][0]["path"] = str(lab.workspace / "changed-path")
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *steps, {"gate": "mutate-reviewed-scope"},
        changed,
        {"gate": "changed-scope-no-reply"}, resolved_step(callback["id"]), *final_turn(lab),
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    head, entry = pending_callback(mcp, receipt, callback["method"])
    assert_callback_evidence(lab, mcp, head, entry, steps)
    reviewed_answer = reply_args(entry, receipt, "file", expected)
    assert entry["file_changes"] != item["changes"]

    lab.peers.release("codex", "mutate-reviewed-scope")
    lab.peers.wait_gate("codex", "changed-scope-no-reply")
    changed_path = item["changes"][0]["path"]
    eventually(lambda: db_read(lab, """
        SELECT event_id FROM codex_evidence WHERE task_id=? AND turn_id=? AND kind='native_record'
        AND json_extract(CAST(payload AS TEXT),'$.frame.params.item.changes[0].path')=?
        """, (head["task_id"], head["turn_id"], changed_path)), bool)
    refused(mcp.call("respond", **reviewed_answer), "permission_changed")
    receive_no_reply_at_gate(lab, "changed-scope-no-reply")
    codex_answer(mcp, receipt)
    assert mcp.close() == 0
    assert native_responses(lab) == []
    assert_no_partial_reply(lab)
    clean_codex_ledgers(lab, connections=(1,))


def test_mcp_admission_closes_before_independent_form_and_cannot_authorize_another_turn(lab):
    admission, admit = callbacks(lab, "admission", rpc_id=0)
    form, select = callbacks(lab, "form", rpc_id=1)
    next_form = callback_step("mcp-form-request", workspace=lab.workspace, turn_id=SECOND_TURN, rpc_id=2)
    method = admission[-1]["send"]["method"]
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(),
        # mcp_verification.jsonl:55–68: separate requests within one turn.
        *admission, {"recv": {"id": 0, "result": admit}}, resolved_step(0),
        *form, {"gate": "before-form-reply"}, {"recv": {"id": 1, "result": select}}, resolved_step(1),
        *final_turn(lab, text="admitted and selected"),
    ])
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN, label="next-callback-turn"), next_form,
        {"gate": "before-other-turn-reply"}, {"recv": {"id": 2, "result": select}}, resolved_step(2),
        *final_turn(lab, turn_id=SECOND_TURN, text="next turn selected", prior_turns=([terminal_turn()],)),
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    task = receipt["task_id"]
    head, approval = pending_callback(mcp, receipt, method)
    assert_callback_evidence(lab, mcp, head, approval, admission)
    assert approval["kind"] == "permission" and approval["options"] == []
    assert approval["params"]["_meta"]["codex_approval_kind"] == "mcp_tool_call"
    admit_args = reply_args(approval, receipt, "admission", admit)
    admitted = mcp.call("respond", **admit_args)
    assert "code" not in admitted and admitted["action_id"]

    form_head, question = pending_callback(mcp, receipt, method, excluding={approval["request_id"]})
    assert ref(form_head) == ref(head)
    assert [row["request_id"] for row in form_head["pending_requests"]] == [question["request_id"]]
    assert question["request_id"] != approval["request_id"] and question["kind"] == "question"
    assert_callback_evidence(lab, mcp, form_head, question, form)
    assert question["request"]["connection_id"] == approval["request"]["connection_id"]
    assert question["request"]["server_name"] == approval["request"]["server_name"]
    assert question["params"]["_meta"] is None
    confirmed = reply_action(mcp, task, approval["request_id"])
    assert confirmed["action_id"] == admitted["action_id"] and confirmed["write_status"] == "written"
    closed = codex_record(lab, task, confirmed["native_receipt"]["native_record_ref"])
    assert closed["direction"] == "in" and closed["method"] == "serverRequest/resolved"
    assert closed["frame"]["params"] == {"threadId": THREAD_ID, "requestId": 0}
    assert ref(closed) == ref(head)
    refused(mcp.call("respond", **admit_args), "binding_mismatch")
    receive_no_reply_at_gate(lab, "before-form-reply")
    selection_args = reply_args(question, receipt, "form", select)
    selected = mcp.call("respond", **selection_args)
    assert "code" not in selected and selected["action_id"] != admitted["action_id"]
    codex_answer(mcp, receipt, "admitted and selected")
    retired(lab, mcp, task)

    second = accepted(mcp.call("followup", task_id=task, request_key="another-callback-turn",
                               instruction="answer a separate form"), "codex")
    other_head, other_form = pending_callback(mcp, second, method)
    assert other_head["turn_id"] != head["turn_id"]
    assert_callback_evidence(lab, mcp, other_head, other_form, [next_form])
    assert other_form["request"]["connection_id"] != question["request"]["connection_id"]
    assert other_form["request_id"] not in {question["request_id"], approval["request_id"]}
    refused(mcp.call("respond", **selection_args), "binding_mismatch")
    receive_no_reply_at_gate(lab, "before-other-turn-reply", connection=2)
    answer = mcp.call("respond", **reply_args(other_form, second, "form", select))
    assert ref(answer) == ref(other_head) and "code" not in answer
    codex_answer(mcp, second, "next turn selected", turn_id=SECOND_TURN)
    assert mcp.close() == 0
    assert native_responses(lab) == [{"id": 0, "result": admit}, {"id": 1, "result": select}]
    assert native_responses(lab, connection=2) == [{"id": 2, "result": select}]
    assert_no_partial_reply(lab, connections=(1, 2))
    clean_codex_ledgers(lab, connections=(1, 2))


@pytest.mark.parametrize("kind", ["command", "file", "permissions", "question", "form"])
def test_callback_duplicate_then_closed_before_first_answer_cannot_write(lab, kind):
    steps, expected = callbacks(lab, kind)
    callback = steps[-1]["send"]
    duplicate = steps[-1] | {"fault": "duplicate-callback"}
    resolved = resolved_step(callback["id"]) | {"fault": "callback-closed-before-reply"}
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *steps, duplicate,
        {"gate": "close-request"}, resolved,
        {"gate": "finish-closed-request"}, *final_turn(lab),
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "close-request")
    _, pending = pending_callback(mcp, receipt, callback["method"])
    recorded = [row for row in lab.peers.events("codex") if row.get("message") == callback]
    assert len(recorded) == 2
    old = reply_args(pending, receipt, kind, expected)
    lab.peers.release("codex", "close-request")
    lab.peers.wait_gate("codex", "finish-closed-request")
    closed = codex_head(mcp, receipt, lambda head: head.get("pending_requests") == [])
    assert closed["prompt_terminal"] is False
    refused(mcp.call("respond", **old), "binding_mismatch")
    receive_no_reply_at_gate(lab, "finish-closed-request")
    codex_answer(mcp, receipt)
    assert mcp.close() == 0
    assert native_responses(lab) == []
    assert_no_partial_reply(lab)
    clean_codex_ledgers(lab, connections=(1,))


def test_same_item_command_callbacks_keep_type_and_independent_requests(lab):
    prefix = callback_step("command-item-started", workspace=lab.workspace)
    item = prefix["send"]["params"]["item"]["id"]
    first = callback_step("command-stdin-first", workspace=lab.workspace, rpc_id=1)
    second = callback_step("command-stdin-second", workspace=lab.workspace, rpc_id="1")
    for step in (first, second):
        step["send"]["params"]["itemId"] = item
    expected = {"decision": "accept"}
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), prefix, first, {"gate": "second-callback"}, second,
        {"recv": {"id": "1", "result": expected}}, resolved_step("1"),
        {"recv": {"id": 1, "result": expected}}, resolved_step(1),
        *final_turn(lab),
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    method = first["send"]["method"]
    _, one = pending_callback(mcp, receipt, method)
    lab.peers.release("codex", "second-callback")
    head, two = pending_callback(mcp, receipt, method, excluding={one["request_id"]})
    assert {one["request_id"], two["request_id"]} == {
        request["request_id"] for request in head["pending_requests"]
    }
    for request in (two, one):
        assert "code" not in mcp.call("respond", **reply_args(request, receipt, "command", expected))
    codex_answer(mcp, receipt)
    assert mcp.close() == 0
    verify_wire_reply(lab, "1", expected)
    verify_wire_reply(lab, 1, expected)
    clean_codex_ledgers(lab, connections=(1,))


def plan_read_only_recovery(lab, items):
    unavailable_turn = terminal_turn(TURN_ID, status="interrupted", completed_at=False)
    history = history_steps(lab.workspace, turns=[[unavailable_turn]], items={TURN_ID: [items]}, other_process=True)
    # This still permits the service to retain an unobservable original without reopening it.
    lab.peers.plan("codex", [
        *initialize_steps(),
        *resume_steps(lab.workspace, optional=True),
        *(step | {"optional_reply": True} for step in history),
    ], connection=2)


def read_disconnected_turn(mcp, receipt, original):
    head = codex_head(mcp, receipt, lambda body: body.get("observation_end_basis")
                      or body.get("state") == "unknown", wait=True)
    assert ref(head) == ref(original) and not head["prompt_terminal"]
    assert wait_original(mcp, head, "unknown")["operation_id"] == receipt["operation_id"]
    [turn] = details(mcp, head["task_id"], "turns", turn_id=head["turn_id"])["turns"]
    assert ref(turn) == ref(original) and not turn["prompt_terminal"]


def assert_disconnected_wire(lab, *, original_replies=()):
    connections = [
        int(ledger.parent.name) for ledger in (lab.peers.root / "codex").glob("*/ledger.jsonl")
    ]
    assert 1 in connections
    clean_codex_ledgers(lab, connections=connections)
    [original] = business_frames(lab)
    assert original[:2] == ("codex", 1) and original[2]["method"] == "turn/start"
    for connection in connections:
        assert tuple(native_responses(lab, connection=connection)) == (original_replies if connection == 1 else ())
        assert not [row for row in lab.peers.events("codex", connection=connection)
                    if row["event"] == "recv_raw" or row.get("pending_bytes", 0)]


@pytest.mark.parametrize("kind", DISCONNECT_CASES)
def test_stdio_disconnect_preserves_original_read_and_rejects_the_old_callback(lab, kind):
    original, answer, item = DISCONNECT_CASES[kind]
    old_step = callback_step(original, workspace=lab.workspace)
    callback = old_step["send"]
    expected = frame(answer, workspace=lab.workspace)["result"]
    opening_item = [callback_step(item, workspace=lab.workspace)] if item else []
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *opening_item, old_step,
        {"gate": "disconnect-pending"}, {"exit": 17, "fault": "disconnect-before-reply"},
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    head, old_request = pending_callback(mcp, receipt, callback["method"])
    [call] = native_calls(lab, "turn/start")
    client_id = call["params"]["clientUserMessageId"]
    history = [user_item(client_id)]
    if item:
        file_event = opening_item[0]["send"]
        scope = file_event["params"]["item"]
        assert scope["id"] == callback["params"]["itemId"] and scope["changes"]
        history.append(scope)
    plan_read_only_recovery(lab, history)
    old_arguments = reply_args(old_request, receipt, kind, expected)
    lab.peers.release("codex", "disconnect-pending")
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit" and row["code"] == 17)
    read_disconnected_turn(mcp, receipt, head)
    refused(mcp.call("respond", **old_arguments), "binding_mismatch")
    assert mcp.close() == 0
    assert_disconnected_wire(lab)


def test_written_callback_reply_is_not_repeated_after_disconnect_before_resolution(lab):
    steps, expected = callbacks(lab, "command", rpc_id=0)
    original = steps[-1]["send"]
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *steps,
        {"recv": {"id": 0, "result": expected}}, {"gate": "disconnect-after-reply"},
        {"exit": 17, "fault": "disconnect-before-resolution"},
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    head, pending = pending_callback(mcp, receipt, original["method"])
    old_args = reply_args(pending, receipt, "command", expected)
    rpc = mcp.begin_call("respond", **old_args)
    lab.peers.wait_gate("codex", "disconnect-after-reply")
    verify_wire_reply(lab, 0, expected)
    original_reply = mcp.receive_call(rpc)
    action_id = original_reply["action_id"]
    assert action_id and original_reply["delivery"]["write_status"] == "written"
    assert original_reply["delivery"]["native_receipt"] is None
    [call] = native_calls(lab, "turn/start")
    plan_read_only_recovery(lab, [user_item(call["params"]["clientUserMessageId"])])
    lab.peers.release("codex", "disconnect-after-reply")
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit" and row["code"] == 17)
    read_disconnected_turn(mcp, receipt, head)
    repeated = mcp.call("respond", **old_args)
    if repeated.get("replayed"):
        assert repeated["action_id"] == action_id
    else:
        refused(repeated, "binding_mismatch")
    readback = details(mcp, receipt["task_id"], "actions")
    [action] = [row for row in readback["actions"] if row.get("request_id") == pending["request_id"]]
    assert action["action_id"] == action_id and action["operation_id"] == head["operation_id"]
    assert action["write_status"] == "written" and action["native_receipt"] is None
    assert mcp.close() == 0
    assert_disconnected_wire(lab, original_replies=({"id": 0, "result": expected},))


def test_partial_callback_reply_never_writes_again_before_or_after_disconnect(lab):
    steps, expected = callbacks(lab, "command", rpc_id=0)
    original = steps[-1]["send"]
    trace = NativeTrace(lab, write={
        "provider": "codex", "match": {"id": 0, "result": expected}, "mode": "partial", "prefix_bytes": 19,
    })
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *steps, {"gate": "partial-callback-holds-transport"},
        {"exit": 17, "fault": "disconnect-after-partial-callback"},
    ])
    mcp = connect(lab, codex=True, env=trace.env)
    receipt, _ = begin_codex(mcp, lab)
    head, pending = pending_callback(mcp, receipt, original["method"])
    args = reply_args(pending, receipt, "command", expected)
    rpc = mcp.begin_call("respond", **args)
    ready = trace.wait("before-write")
    port = "codex", ready["child_pid"]
    prefix = trace.streams()[port]
    assert ready["frame"] == {"id": 0, "result": expected}
    trace.release("before-write")
    cut = trace.wait("write-fault")
    assert cut["written"] == 19
    initial = mcp.receive_call(rpc)
    if "code" in initial:
        assert initial["this_call_may_have_sent"] is True
    else:
        assert initial["delivery"]["write_status"] == "unknown"

    def saved_action():
        [row] = [row for row in details(mcp, head["task_id"], "actions")["actions"]
                 if row["request_id"] == pending["request_id"]]
        assert row["operation_id"] == head["operation_id"] and row["turn_id"] == head["turn_id"]
        assert row["write_status"] == row["phase"] == "unknown" and row["attempt_no"] == 1
        assert row["native_receipt"] is None
        return row

    first = saved_action()
    for after_disconnect in (False, True):
        if after_disconnect:
            [start] = native_calls(lab, "turn/start")
            plan_read_only_recovery(lab, [user_item(start["params"]["clientUserMessageId"])])
            lab.peers.release("codex", "partial-callback-holds-transport")
            lab.peers.wait_for("codex", lambda row: row["event"] == "exit" and row["code"] == 17)
            read_disconnected_turn(mcp, receipt, head)
        repeated = mcp.call("respond", **args)
        if repeated.get("replayed"):
            assert repeated["action_id"] == first["action_id"]
            assert repeated["delivery"]["write_status"] == "unknown"
        else:
            refused(repeated, "binding_mismatch")
        assert saved_action() == first
        assert trace.streams()[port] == prefix + bytes.fromhex(cut["prefix_hex"])
    assert mcp.close() == 0
    assert len(business_frames(lab)) == 1
    assert not native_responses(lab) and not native_responses(lab, connection=2)
    for other, data in trace.streams().items():
        if other != port:
            assert all(json.loads(line)["method"] in {
                "initialize", "initialized", "thread/read", "thread/resume", "thread/turns/list", "thread/items/list",
            } for line in data.splitlines())


def unsupported_request(lab, variant):
    binding = {"threadId": THREAD_ID, "turnId": TURN_ID}
    if variant == "url":
        return {"method": "mcpServer/elicitation/request", "params": binding | {
            "mode": "url", "serverName": "offline", "message": "synthetic URL",
            "url": "https://example.invalid/approval", "elicitationId": "offline-url",
        }}
    if variant == "challenge":
        return {"method": "mcpServer/elicitation/request", "params": binding | {
            "mode": "openai/userVerification", "serverName": "offline",
            "title": "Offline challenge", "description": "Synthetic fixture", "challenge": "offline",
        }}
    if variant == "dynamic":
        return frame("dynamic-tool-request", workspace=lab.workspace, **{
            "thread_id": THREAD_ID, "turn_id": TURN_ID,
        })
    if variant == "legacy-command":
        return {"method": "execCommandApproval", "params": {
            "conversationId": THREAD_ID, "callId": "legacy-command", "command": ["printf", "offline"],
            "cwd": str(lab.workspace), "parsedCmd": [],
        }}
    if variant == "legacy-file":
        return {"method": "applyPatchApproval", "params": {
            "conversationId": THREAD_ID, "callId": "legacy-file", "fileChanges": {},
        }}
    if variant == "account":
        return {"method": "account/chatgptAuthTokens/refresh", "params": {
            "reason": "unauthorized", "previousAccountId": "offline-account-payload",
        }}
    if variant == "attestation":
        return {"method": "attestation/generate", "params": {}}
    if variant == "file-without-item":
        return frame("file-original", workspace=lab.workspace, thread_id=THREAD_ID, turn_id=TURN_ID)
    request = frame("question-request", thread_id=THREAD_ID, turn_id=TURN_ID)
    # Unlike a form, the tool request schema requires the native turn ID.
    request["params"].pop("turnId")
    return request


def callback_diagnostic_original(lab, task, diagnostic, request_frame, code):
    method = request_frame["method"]
    params = request_frame["params"]
    identity = diagnostic["request"]
    expected_thread = THREAD_ID if params.get("threadId") == THREAD_ID else None
    assert diagnostic["code"] == code and diagnostic["method"] == method
    assert diagnostic["mode"] == params.get("mode")
    original = codex_record(lab, task, diagnostic["native_record_ref"])
    assert original["direction"] == "in" and original["method"] == method
    assert original["frame"]["method"] == method
    assert original["frame"]["id"] == request_frame["id"]
    assert type(original["frame"]["id"]) is type(request_frame["id"])
    assert identity | {"native_turn_id": None} == {
        "connection_id": original["connection_id"], "owner_epoch": original["owner_epoch"],
        "thread_id": expected_thread, "native_turn_id": None, "method": method,
        "rpc_id": request_frame["id"], "item_id": params.get("itemId"),
        "approval_id": params.get("approvalId"), "server_name": params.get("serverName"),
    }
    assert type(identity["rpc_id"]) is type(request_frame["id"])
    return original


def assert_callback_diagnostic(lab, head, diagnostic, request_frame, code, *, native_turn):
    original = callback_diagnostic_original(lab, head["task_id"], diagnostic, request_frame, code)
    assert diagnostic.get("turn_id") == (head["turn_id"] if native_turn else None)
    assert diagnostic.get("native_turn_id") == diagnostic["request"]["native_turn_id"] == native_turn
    assert original["turn_id"] == diagnostic.get("turn_id") and original["native_turn_id"] == native_turn
    if native_turn:
        assert original["operation_id"] == diagnostic["operation_id"] == head["operation_id"]
        assert original["thread_id"] == THREAD_ID
    return original


@pytest.mark.parametrize("variant", ["url", "challenge", "dynamic", "legacy-command", "legacy-file",
                                      "account", "attestation", "unbound", "file-without-item"])
def test_unsupported_or_unbound_native_requests_are_visible_and_get_one_safe_error(lab, variant):
    rpc_id = 0 if variant in {"url", "account", "unbound"} else "0"
    invalid = unsupported_request(lab, variant) | {"id": rpc_id}
    unbound = variant in {"unbound", "file-without-item"}
    code = -32602 if unbound else -32601
    diag_code = "native_callback_unbound" if unbound else "unsupported_native_callback"
    history = history_steps(lab.workspace, items={TURN_ID: [[]]}) if variant == "file-without-item" else []
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *history, {"gate": "inject-unsupported-callback"},
        {"send": invalid, "fault": f"unsupported-{variant}"},
        {"recv": {"id": rpc_id, "error": {"code": code}}},
        {"gate": "status-sees-diagnostic"}, *final_turn(lab),
    ])
    waiting = lab.directory / "batch-wait-entered"
    mcp = connect(lab, codex=True, env={"PYTHONPATH": str(WAIT_WITNESS),
                                       "CHANCERY_TEST_CODEX_WAIT_ENTERED": str(waiting)})
    receipt, _ = begin_codex(mcp, lab)
    head = active_turn(mcp, receipt)
    assert head["state"] == "running" and not head.get("diagnostic")
    rpc = mcp.begin_call("wait", tasks=[ref(head)], seconds=5)
    eventually(waiting.exists, bool)
    lab.peers.release("codex", "inject-unsupported-callback")
    lab.peers.wait_gate("codex", "status-sees-diagnostic")
    mixed = mcp.receive_call(rpc)
    assert mixed["wait_timed_out"] is False
    assert not any(mixed[bucket] for bucket in ("completed", "needs_interaction", "unknown"))
    [batch_item] = mixed["in_flight"]
    assert ref(batch_item) == ref(head) and batch_item["prompt_terminal"] is False
    status = mcp.call("status", task_id=head["task_id"])
    assert ref(status) == ref(head)
    assert status["prompt_terminal"] is False and not status.get("pending_requests")
    waited = mcp.call("wait", task_id=status["task_id"], seconds=2.0)
    assert waited["wait_timed_out"] is False and ref(waited) == ref(head)
    [retained] = details(mcp, head["task_id"], "diagnostics")["diagnostics"]
    diagnostic = status["diagnostic"]
    assert diagnostic == waited["diagnostic"] == batch_item["diagnostic"] == retained["diagnostic"]
    known_turn = TURN_ID if invalid["params"].get("turnId") == TURN_ID else None
    original = assert_callback_diagnostic(lab, head, diagnostic, invalid, diag_code, native_turn=known_turn)
    if variant == "account":
        assert original["frame"] == {"method": invalid["method"], "id": rpc_id, "payloadOmitted": True}
        assert "offline-account-payload" not in json.dumps((status, waited, mixed, retained))
    actions = details(mcp, head["task_id"], "actions")["actions"]
    [action] = [row for row in actions if row["kind"] == "callback_error"]
    assert action["action_id"] and action["attempt_no"] == 1 and action["write_status"] == "written"
    assert action["turn_id"] == diagnostic.get("turn_id")
    assert action["native_receipt"] is None and action["evidence"]["write_receipt_ref"]
    ident = diagnostic["request"]
    target = action["target"]
    assert target["connection_id"] == ident["connection_id"] and target["owner_epoch"] == ident["owner_epoch"]
    assert target["method"] == ident["method"] and target["native_request_id"] == rpc_id
    assert type(target["native_request_id"]) is type(rpc_id)
    outgoing = codex_record(lab, head["task_id"], action["evidence"]["write_ref"])
    [error] = native_responses(lab)
    assert outgoing["direction"] == "out" and outgoing["action_id"] == action["action_id"]
    assert outgoing["connection_id"] == ident["connection_id"] and outgoing["owner_epoch"] == ident["owner_epoch"]
    assert outgoing["turn_id"] == diagnostic.get("turn_id")
    if known_turn is not None:
        assert outgoing["operation_id"] == action["operation_id"] == head["operation_id"]
    assert outgoing["method"] == invalid["method"] and outgoing["frame"] == error
    assert type(error["id"]) is type(rpc_id) and error["id"] == rpc_id and error["error"]["code"] == code
    assert "result" not in error
    receive_no_reply_at_gate(lab, "status-sees-diagnostic")
    codex_answer(mcp, receipt)
    assert mcp.close() == 0
    assert native_responses(lab) == [error]
    assert_no_partial_reply(lab)
    if variant == "account":
        assert_absent_from_product_state(lab, mcp, "offline-account-payload")
    clean_codex_ledgers(lab, connections=(1,))


def test_account_notification_is_recorded_without_callback_reply(lab):
    # The notice is recorded in core.jsonl:22 with its account payload omitted.
    # Supply only schema-defined synthetic fields from AccountUpdatedNotification.
    notice = {"method": "account/updated", "params": {"authMode": "chatgpt", "planType": "plus"}}
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"send": notice, "fault": "account-notification-no-write"},
        {"gate": "after-account-notification"}, *final_turn(lab),
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "after-account-notification")
    head = active_turn(mcp, receipt)
    [(payload,)] = eventually(lambda: db_read(lab, """
        SELECT payload FROM codex_evidence WHERE task_id=? AND kind='native_record'
        AND json_extract(CAST(payload AS TEXT),'$.method')='account/updated'
        """, (head["task_id"],)), bool)
    original = json.loads(payload)
    assert original["direction"] == "in"
    assert original["frame"] == {"method": notice["method"], "payloadOmitted": True}
    status = mcp.call("status", task_id=head["task_id"])
    assert ref(status) == ref(head) and status["prompt_terminal"] is False
    assert not status.get("pending_requests") and not status.get("diagnostic")
    [prompt] = details(mcp, head["task_id"], "actions")["actions"]
    assert prompt["kind"] == "prompt"
    receive_no_reply_at_gate(lab, "after-account-notification")
    codex_answer(mcp, receipt)
    assert mcp.close() == 0
    assert native_responses(lab) == []
    assert_no_partial_reply(lab)
    clean_codex_ledgers(lab, connections=(1,))


def test_cold_observation_records_callback_without_any_control_reply(lab):
    lab.peers.plan("codex", [*opening(lab), *turn_steps()])
    first = connect(lab, codex=True)
    receipt, _ = begin_codex(first, lab)
    head = active_turn(first, receipt)
    opening_record = codex_record(lab, head["task_id"], head["native_start_evidence"]["native_record_ref"])
    assert (opening_record["operation_id"], opening_record["turn_id"]) == (head["operation_id"], head["turn_id"])
    assert opening_record["direction"] == "in" and opening_record["method"] == "turn/started"
    [binding] = db_read(lab, """
        SELECT operation_id, thread_id, native_turn_id FROM codex_task_turn WHERE task_id=? AND turn_id=?
    """, (head["task_id"], head["turn_id"]))
    assert binding == (head["operation_id"], opening_record["thread_id"], opening_record["native_turn_id"])
    operation, thread, native_turn = binding
    [prompt] = details(first, head["task_id"], "actions")["actions"]
    assert prompt["kind"] == "prompt" and prompt["write_status"] == "written"
    [prompt_frame] = native_calls(lab, "turn/start")
    client_id = prompt_frame["params"]["clientUserMessageId"]
    assert first.kill() < 0
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit")
    leave_original_process_unverified(lab, head)

    # recovery_cross.jsonl:194–213 demonstrates the second process's read path.
    # Inject the dynamic_tools.jsonl:44 shape during its history lookup locally.
    # The original native peer received no dynamic callback and cannot resend one.
    injected = callback_step("dynamic-tool-request", workspace=lab.workspace, rpc_id="observe-only")
    injected["fault"] = "unsupported-callback-on-observation"
    params = injected["send"]["params"]
    opened = opening_record["frame"]["params"]
    assert (params["threadId"], params["turnId"]) == (opened["threadId"], opened["turn"]["id"]) == (thread, native_turn)
    query = {"threadId": THREAD_ID, "itemsView": "notLoaded"}
    unproved = terminal_turn(status="interrupted", completed_at=False)
    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, items={TURN_ID: [[user_item(client_id)]]}, other_process=True),
        {"recv": {"method": "thread/turns/list", "params": query}, "capture_id": "observed-history"},
        injected, {"gate": "before-observation-history-response"},
        {"send": {"result": {"data": [unproved], "nextCursor": None, "backwardsCursor": None}},
         "reply_to": "observed-history"},
    ], connection=2)
    gate = "before-observation-history-response"
    with observe_codex_history(lab, head, connection=2, gate=gate) as observed:
        [(payload,)] = eventually(lambda: db_read(lab, """
            SELECT payload FROM codex_evidence WHERE task_id=? AND kind='diagnostic'
            AND json_extract(CAST(payload AS TEXT),'$.code')='unsupported_native_callback'
            """, (head["task_id"],)), bool)
        observed_fact = json.loads(payload)
        receive_no_reply_at_gate(lab, gate, connection=2)
    last = codex_head(observed, receipt, lambda body: body.get("observation_end_basis"), wait=True)
    assert ref(last) == ref(head) and last["prompt_terminal"] is False
    diagnostic = last["diagnostic"]
    batch = wait_original(observed, head, "unknown")
    assert batch["diagnostic"] == diagnostic and not batch["prompt_terminal"]
    assert batch["observation_end_basis"] == last["observation_end_basis"]
    assert diagnostic["native_record_ref"] == observed_fact["native_record_ref"]
    original = callback_diagnostic_original(lab, head["task_id"], diagnostic, injected["send"],
                                            "unsupported_native_callback")
    identity_fields = {"operation_id": operation, "turn_id": head["turn_id"], "native_turn_id": native_turn}
    for record in (diagnostic, observed_fact, original):
        for field, bound in identity_fields.items():
            assert record.get(field) in (None, bound), (field, record)
    for record in (diagnostic, observed_fact):
        assert record["request"].get("native_turn_id") in (None, native_turn)
    observed_params = original["frame"]["params"]
    assert (observed_params["threadId"], observed_params["turnId"]) == (thread, native_turn)
    assert original["thread_id"] == thread
    assert original["connection_id"] != prompt["target"]["connection_id"]
    assert original["owner_epoch"] > prompt["target"]["owner_epoch"]
    assert last.get("pending_requests") == []
    assert batch.get("pending_requests") == []
    [retained] = details(observed, head["task_id"], "actions")["actions"]
    assert retained["action_id"] == prompt["action_id"] and retained["kind"] == "prompt"
    assert observed.close() == 0
    methods = [message.get("method") for message in lab.peers.received("codex", connection=2)]
    assert methods[:2] == ["initialize", "initialized"]
    assert {"thread/read", "thread/turns/list"} <= set(methods[2:]) <= {
        "thread/read", "thread/turns/list", "thread/items/list",
    }
    assert_disconnected_wire(lab)
