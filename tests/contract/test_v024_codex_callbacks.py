"""Native callback identity, scope, and safe handling through Codex MCP stdio."""

from copy import deepcopy
import hashlib
import json
from pathlib import Path
from uuid import uuid4

import pytest

from chancery.common import fingerprint
from chancery.tasks.codex import _inbound_evidence
from tests.contract.mcp_cases import accepted, db_read, details, eventually, pages, ref, refused
from peers.codex_frames import (
    THREAD_ID, TURN_ID, callback_step, frame, history_steps, initialize_steps, plan_codex_resume, resolved_step,
    terminal_turn, turn_steps, user_item,
)
from tests.contract.v024_cases import business_frames, connect, leave_original_process_unverified, wait_original
from tests.contract.v024_codex_cases import (
    SECOND_TURN, active_turn, begin_codex, clean_codex_ledgers, codex_answer, codex_head, final_turn,
    native_calls, native_responses, observe_codex_history, opening,
)
from tests.contract.v024_faults import NativeTrace


pytestmark = pytest.mark.v024("a")


WAIT_WITNESS = Path(__file__).resolve().parents[1] / "fixtures/v024_codex_callback_wait"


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
    assert entry["source_snapshot_sha256"] and entry["generation"] is not None
    return head, entry


def reply_args(entry, receipt, kind, native_answer):
    base = {"task_id": receipt["task_id"], "request_id": entry["request_id"]}
    if entry["kind"] == "permission":
        base.update(review_sha256=entry["review_sha256"], source_snapshot_sha256=entry["source_snapshot_sha256"])
    if kind == "command":
        decision = native_answer["decision"]
        identifier = decision if isinstance(decision, str) else f"decision:{fingerprint(decision)}"
        [option] = [opt for opt in entry["options"] if opt["option_id"] == identifier]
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


def assert_callback_evidence(lab, mcp, head, entry, steps):
    inbound = steps[-1]["send"]
    arguments = {"task_id": head["task_id"], "request_id": entry["request_id"]}
    link = mcp.call("result", **arguments)
    assert ref(link) == ref(head) and link["readable_detail"] is True
    page, text = pages(mcp, "result", **arguments)
    assert ref(page) == ref(head) and page["snapshot_sha256"] == link["source_snapshot_sha256"]
    assert hashlib.sha256(text.encode()).hexdigest() == link["source_snapshot_sha256"]
    fields = ("acceptance", "write_status", "native_prompt_send_unknown")
    for response in (link, page):
        assert {key: response[key] for key in fields} == {key: head[key] for key in fields}
    if inbound["method"] == "item/commandExecution/requestApproval":
        first = mcp.call("result", offset=0, limit=32, **arguments)
        assert not first["eof"]
        paging = {"offset": first["next_offset"], "limit": 32, **arguments}
        later = mcp.call("result", snapshot_sha256=first["snapshot_sha256"], **paging)
        assert ref(later) == ref(head) and later["text"] == text[later["offset"]:later["next_offset"]]
        for response in (first, later):
            assert {key: response[key] for key in fields} == {key: head[key] for key in fields}
        refused(mcp.call("result", snapshot_sha256="0" * 64, **paging), "source_unavailable")
    scope = json.loads(text)
    request, binding = scope["request"], scope["binding"]
    assert ref(request) == ref(binding) == ref(head)
    assert request["params"] == inbound["params"] and request["method"] == inbound["method"]
    assert (type(request["native_request_id"]), request["native_request_id"]) == (type(inbound["id"]), inbound["id"])
    assert binding["session_id"] == inbound["params"]["threadId"]
    assert request["native_record_ref"] == binding["request_native_record_ref"]
    assert link["review_sha256"] == entry["review_sha256"] and len(scope["scope_sha256"]) == 64
    [(raw, digest, seq, connection)] = db_read(lab, """
        SELECT i.body,i.sha,i.seq,i.conn FROM interaction i JOIN operation o ON o.id=i.op
        WHERE o.operation_id=? AND i.request_id=? AND i.part='request'
    """, (head["operation_id"], entry["request_id"]))
    assert json.loads(raw) == inbound and hashlib.sha256(raw).digest() == digest
    assert binding["connection_id"] == connection
    assert request["native_record_ref"] == f"receive:{seq}:{digest.hex()}"
    if inbound["method"] == "item/fileChange/requestApproval":
        item = steps[0]["send"]["params"]["item"]
        assert item["id"] == inbound["params"]["itemId"] and scope["file_changes"] == item["changes"]
    return scope


def assert_callback_arrivals(lab, head, entry, inbound):
    wire = [event["message"] for event in lab.peers.events("codex")
            if event["event"] == "send" and event["message"].get("method") == inbound["method"]]
    assert wire == [inbound]
    [stored] = db_read(lab, """
        SELECT i.body,i.seq,b.connection_id FROM interaction i JOIN operation o ON o.id=i.op
        JOIN turn b ON b.op=i.op AND b.connection_id=i.conn
        WHERE o.operation_id=? AND i.part='request' AND i.request_id=?
    """, (head["operation_id"], entry["request_id"]))
    body, sequence, connection = stored
    assert json.loads(body) == inbound and sequence > 0 and connection


def receive_no_reply_at_gate(lab, name, *, connection=1):
    lab.peers.release("codex", name, connection=connection)
    fence = lab.peers.wait_for("codex", lambda row: row["event"] == "gate_open" and row["gate"] == name,
                               connection=connection)
    assert fence["pending_frames"] == fence["pending_bytes"] == 0, fence


def assert_no_partial_reply(lab, *, connections=(1,)):
    for connection in connections:
        assert not [event for event in lab.peers.events("codex", connection=connection)
                    if event["event"] == "recv_raw" or event.get("pending_bytes", 0)]


def reply_action(lab, mcp, task, request_id):
    [(action_id,)] = db_read(lab, """
        SELECT a.action_id FROM action a JOIN interaction i ON i.id=a.interaction JOIN task t ON t.id=a.task
        WHERE t.task_id=? AND a.kind='reply' AND i.request_id=?
    """, (task, request_id))
    [action] = [row for row in details(mcp, task, "actions") if row["action_id"] == action_id]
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
    assert_callback_arrivals(lab, head, entry, inbound)
    arguments = reply_args(entry, receipt, kind, expected)

    if kind == "command":
        options = entry["options"]
        assert [option["option_id"] for option in options] == [
            decision if isinstance(decision, str) else f"decision:{fingerprint(decision)}"
            for decision in params["availableDecisions"]
        ]
        assert all(option["respondable"] is True for option in options)
        for absent in ("decline", "acceptForSession"):
            refused(mcp.call("respond", **(arguments | {"option_id": absent})), "invalid_params")
        broadened = {"content": {"command": "synthetic-different-command", "cwd": str(lab.workspace.parent)}}
        refused(mcp.call("respond", **(arguments | broadened)), "invalid_params")
        refused(mcp.call("respond", **(arguments | {"review_sha256": "0" * 64})), "permission_review_required")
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
        for field in ("review_sha256", "source_snapshot_sha256"):
            refused(mcp.call("respond", **(arguments | {field: "0" * 64})), "invalid_params")
    if kind == "nonblocking":
        assert db_read(lab, "SELECT c.pause FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?",
                       (head["operation_id"],)) == [(None,)]
    if kind in ("file", "permissions", "form", "admission"):
        assert entry["options"] == []
    if kind == "admission":
        source = mcp.call("result", task_id=receipt["task_id"], request_id=entry["request_id"], offset=0)
        assert source["eof"] and ref(source) == ref(head)
        arguments["source_snapshot_sha256"] = source["source_snapshot_sha256"]

    receive_no_reply_at_gate(lab, "before-valid-answer")
    rpc = mcp.begin_call("respond", **arguments)
    lab.peers.wait_gate("codex", "before-response-resolution")
    verify_wire_reply(lab, rpc_id, expected)
    answer = mcp.receive_call(rpc)
    assert "code" not in answer and answer["action_id"]
    assert ref(answer) == ref(head)
    action = reply_action(lab, mcp, receipt["task_id"], entry["request_id"])
    assert action["action_id"] == answer["action_id"] and action["phase"] == "sent"
    assert answer["write_status"] == "written"
    if secret:
        assert secret not in json.dumps((entry, action, answer))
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
    scope = assert_callback_evidence(lab, mcp, head, entry, steps)
    reviewed_answer = reply_args(entry, receipt, "file", expected)
    assert scope["file_changes"] != item["changes"]

    lab.peers.release("codex", "mutate-reviewed-scope")
    lab.peers.wait_gate("codex", "changed-scope-no-reply")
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
    approval_scope = assert_callback_evidence(lab, mcp, head, approval, admission)
    assert approval["kind"] == "permission" and approval["options"] == []
    assert approval_scope["request"]["params"]["_meta"]["codex_approval_kind"] == "mcp_tool_call"
    admit_args = reply_args(approval, receipt, "admission", admit)
    source = mcp.call("result", task_id=task, request_id=approval["request_id"], offset=0)
    refused(mcp.call("respond", **{key: value for key, value in admit_args.items() if key != "source_snapshot_sha256"}),
            "permission_review_required")
    refused(mcp.call("respond", **(admit_args | {"source_snapshot_sha256": "0" * 64})), "permission_review_required")
    assert admit_args["source_snapshot_sha256"] == source["source_snapshot_sha256"]
    admitted = mcp.call("respond", **admit_args)
    assert "code" not in admitted and admitted["action_id"]

    form_head, question = pending_callback(mcp, receipt, method, excluding={approval["request_id"]})
    assert ref(form_head) == ref(head)
    assert [row["request_id"] for row in form_head["pending_requests"]] == [question["request_id"]]
    assert question["request_id"] != approval["request_id"] and question["kind"] == "question"
    question_scope = assert_callback_evidence(lab, mcp, form_head, question, form)
    assert question_scope["binding"]["connection_id"] == approval_scope["binding"]["connection_id"]
    assert question_scope["request"]["params"]["serverName"] == approval_scope["request"]["params"]["serverName"]
    assert question_scope["request"]["params"]["_meta"] is None
    confirmed = reply_action(lab, mcp, task, approval["request_id"])
    assert confirmed["action_id"] == admitted["action_id"] and confirmed["phase"] == "confirmed"
    assert any(event.get("message", {}).get("method") == "serverRequest/resolved"
               and event["message"]["params"] == {"threadId": THREAD_ID, "requestId": 0}
               for event in lab.peers.events("codex"))
    refused(mcp.call("respond", **admit_args), "binding_mismatch")
    receive_no_reply_at_gate(lab, "before-form-reply")
    selection_args = reply_args(question, receipt, "form", select)
    selected = mcp.call("respond", **selection_args)
    assert "code" not in selected and selected["action_id"] != admitted["action_id"]
    codex_answer(mcp, receipt, "admitted and selected")
    assert mcp.close() == 0
    mcp = connect(lab, codex=True)

    second = accepted(mcp.call("followup", task_id=task, request_key="another-callback-turn",
                               instruction="answer a separate form"), "codex")
    other_head, other_form = pending_callback(mcp, second, method)
    assert other_head["turn_id"] != head["turn_id"]
    other_scope = assert_callback_evidence(lab, mcp, other_head, other_form, [next_form])
    assert other_scope["binding"]["connection_id"] != question_scope["binding"]["connection_id"]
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
    completed = codex_answer(mcp, receipt)
    refusal = mcp.call("respond", **old)
    refused(refusal, "binding_mismatch")
    assert ref(refusal) == ref(completed) and "action_id" not in refusal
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
    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, items={TURN_ID: [items]}, other_process=True),
        {"recv": {"method": "thread/turns/list", "params": {"threadId": THREAD_ID, "itemsView": "notLoaded"}},
         "capture_id": "original-lookup"},
        {"gate": "observing-disconnected-original"},
        {"send": {"result": {"data": [unavailable_turn], "nextCursor": None, "backwardsCursor": None}},
         "reply_to": "original-lookup"},
    ], connection=2)


def read_disconnected_turn(lab, mcp, receipt, original, response):
    gate = "observing-disconnected-original"
    lab.peers.wait_gate("codex", gate, connection=2)
    query = """
        SELECT a.action_id,a.phase,a.attempt,a.receipt FROM action a JOIN operation o ON a.op=o.id
        WHERE o.operation_id=? AND a.kind='reply' ORDER BY a.id
    """
    before = db_read(lab, query, (original["operation_id"],))
    refusing = mcp.call("respond", **response)
    refused(refusing, "recovery_unavailable")
    assert ref(refusing) == ref(original) and refusing["request_id"] == response["request_id"]
    assert refusing["reason"] == "recovery_in_progress"
    assert db_read(lab, query, (original["operation_id"],)) == before
    assert native_responses(lab, connection=2) == []
    lab.peers.release("codex", gate, connection=2)
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)
    codex_head(mcp, receipt, lambda body: not body.get("recovery"))
    head = codex_head(mcp, receipt, lambda body: body.get("observation_end_basis")
                      or body.get("state") == "unknown", wait=True)
    assert ref(head) == ref(original) and not head["prompt_terminal"]
    assert wait_original(mcp, head, "unknown")["operation_id"] == receipt["operation_id"]
    [turn] = [row for row in details(mcp, head["task_id"], "turns", turn_id=head["turn_id"])
              if row["turn_id"] == head["turn_id"]]
    assert ref(turn) == ref(original) and turn["terminal_kind"] is None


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
    read_disconnected_turn(lab, mcp, receipt, head, old_arguments)
    refusal = mcp.call("respond", **old_arguments)
    refused(refusal, "native_writer_unavailable")
    assert ref(refusal) == ref(head) and refusal["request_id"] == old_request["request_id"]
    unknown = mcp.call("respond", **(old_arguments | {"request_id": uuid4().hex}))
    refused(unknown, "binding_mismatch")
    assert "action_id" not in unknown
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
    assert action_id and original_reply["write_status"] == "written"
    [call] = native_calls(lab, "turn/start")
    plan_read_only_recovery(lab, [user_item(call["params"]["clientUserMessageId"])])
    lab.peers.release("codex", "disconnect-after-reply")
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit" and row["code"] == 17)
    read_disconnected_turn(lab, mcp, receipt, head, old_args)
    repeated = mcp.call("respond", **old_args)
    refused(repeated, "action_already_recorded")
    assert ref(repeated) == ref(head) and repeated["request_id"] == pending["request_id"]
    action = reply_action(lab, mcp, receipt["task_id"], pending["request_id"])
    assert action["action_id"] == action_id and action["phase"] == "sent"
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
        assert initial["write_status"] == "unknown"

    def saved_action():
        row = reply_action(lab, mcp, head["task_id"], pending["request_id"])
        assert row["phase"] == "unknown" and row["attempt"] == 1
        return row

    first = saved_action()
    for after_disconnect in (False, True):
        if after_disconnect:
            [start] = native_calls(lab, "turn/start")
            plan_read_only_recovery(lab, [user_item(start["params"]["clientUserMessageId"])])
            lab.peers.release("codex", "partial-callback-holds-transport")
            lab.peers.wait_for("codex", lambda row: row["event"] == "exit" and row["code"] == 17)
            read_disconnected_turn(lab, mcp, receipt, head, args)
        repeated = mcp.call("respond", **args)
        refused(repeated, "action_already_recorded")
        assert ref(repeated) == ref(head) and repeated["request_id"] == pending["request_id"]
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


@pytest.mark.parametrize("variant", ["url", "challenge", "dynamic", "legacy-command", "legacy-file",
                                      "account", "attestation", "unbound", "file-without-item"])
def test_unsupported_native_requests_send_at_most_one_bound_error(lab, variant):
    rpc_id = 0 if variant in {"url", "account", "unbound"} else "0"
    invalid = unsupported_request(lab, variant) | {"id": rpc_id}
    bound = variant in {"url", "challenge", "dynamic", "file-without-item"}
    code = -32602 if variant == "file-without-item" else -32601
    history = history_steps(lab.workspace, items={TURN_ID: [[]]}) if variant == "file-without-item" else []
    receive = [{"recv": {"id": rpc_id, "error": {"code": code}}}] if bound else []
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *history, {"gate": "inject-unsupported-callback"},
        {"send": invalid, "fault": f"unsupported-{variant}"}, *receive,
        {"gate": "verify-unsupported-callback"}, *final_turn(lab),
    ])
    waiting = lab.directory / "batch-wait-entered"
    mcp = connect(lab, codex=True, env={"PYTHONPATH": str(WAIT_WITNESS),
                                       "CHANCERY_TEST_CODEX_WAIT_ENTERED": str(waiting)})
    receipt, _ = begin_codex(mcp, lab)
    head = codex_head(mcp, receipt, lambda body: body.get("native_start_evidence"))
    assert head["state"] == "running" and "diagnostic" not in head
    rpc = mcp.begin_call("wait", tasks=[ref(head)], seconds=5)
    eventually(waiting.exists, bool)
    lab.peers.release("codex", "inject-unsupported-callback")
    lab.peers.wait_gate("codex", "verify-unsupported-callback")
    mixed = mcp.receive_call(rpc)
    assert mixed["wait_timed_out"] is False, mixed
    assert mixed["completed"] == mixed["needs_interaction"] == mixed["unknown"] == []
    [batch] = mixed["in_flight"]
    assert ref(batch) == ref(head) and batch["prompt_terminal"] is False
    status = mcp.call("status", task_id=head["task_id"])
    assert ref(status) == ref(head) and status["prompt_terminal"] is False and status["pending_requests"] == []
    waited = mcp.call("wait", task_id=head["task_id"], seconds=2)
    assert waited["wait_timed_out"] is False and ref(waited) == ref(head)
    retained = details(mcp, head["task_id"], "diagnostics", turn_id=head["turn_id"])
    diagnostic = status["diagnostic"]
    assert diagnostic == waited["diagnostic"] == batch["diagnostic"] == retained["diagnostic"]
    expected = "native_callback_unbound" if variant in ("unbound", "file-without-item") else "unsupported_native_callback"
    assert (diagnostic["operation_id"], diagnostic["turn_id"], diagnostic["code"]) == (
        head["operation_id"], head["turn_id"], expected,
    )
    assert diagnostic["request_scope"] == ("original_turn" if bound else "connection_only")
    start = head["native_start_evidence"]["native_record_ref"]
    evidence, request = diagnostic["native_record_ref"], diagnostic["request"]
    assert evidence["sequence"] > start["sequence"] and evidence["source"] == "codex_app_server"
    assert status["progress"]["last_durable_seq"] >= evidence["sequence"]
    assert request["rpc_id"] == rpc_id and type(request["rpc_id"]) is type(rpc_id)
    assert request["method"] == invalid["method"]
    for key in ("connection_id", "owner_epoch"):
        assert request[key] == evidence[key] == start[key]
    assert request["native_turn_id"] == evidence["native_turn_id"] == (TURN_ID if bound else None)
    assert request["thread_id"] == (THREAD_ID if invalid["params"].get("threadId") == THREAD_ID else None)
    original = _inbound_evidence(invalid["method"], invalid, rejected=True)
    assert evidence["sha256"] == fingerprint(original)
    if variant == "account":
        assert original == {"method": invalid["method"], "id": rpc_id, "payloadOmitted": True}
        assert "offline-account-payload" not in json.dumps((status, waited, mixed, retained))
    if bound:
        def action_audit():
            return next((row for row in mcp.call("info", section="calls")["records"]
                         if row["tool"] == "native_callback_error"), None)

        audit = eventually(action_audit, bool)
        assert audit["jsonrpc_id"] == rpc_id and type(audit["jsonrpc_id"]) is type(rpc_id)
        assert ref(audit) == ref(head) and audit["output"]["code"] == expected
        assert audit["input_sha256"] == evidence["sha256"]
        assert audit["output"]["operation_delivery"]["write_status"] == "written"
        [error] = native_responses(lab)
        assert error == {"id": rpc_id, "error": {"code": code, "message": (
            "Unsupported Codex callback" if code == -32601 else "Invalid Codex callback"
        )}}
    else:
        assert not native_responses(lab)
        assert not db_read(lab, "SELECT action_id FROM action WHERE kind='callback_error'")
    receive_no_reply_at_gate(lab, "verify-unsupported-callback")
    codex_answer(mcp, receipt)
    assert mcp.close() == 0
    assert len(native_responses(lab)) == int(bound)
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
    status = mcp.call("status", task_id=head["task_id"])
    assert ref(status) == ref(head) and status["prompt_terminal"] is False
    assert not status.get("pending_requests") and not status.get("diagnostic")
    actions = details(mcp, head["task_id"], "actions")
    assert len([row for row in actions if row["kind"] == "prompt"]) == 1
    assert not any(row["kind"] in ("reply", "callback_error") for row in actions)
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
    head = codex_head(first, receipt, lambda body: body.get("native_start_evidence"))
    [binding] = details(first, head["task_id"], "turns", turn_id=head["turn_id"])
    assert ref(binding) == ref(head)
    assert binding["thread_id"] == THREAD_ID and binding["native_turn_id"] == TURN_ID
    assert head["native_start_evidence"]["kind"] == "turn/started"
    [prompt] = [row for row in details(first, head["task_id"], "actions") if row["kind"] == "prompt"]
    assert prompt["phase"] == "sent"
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
    assert injected["send"]["params"]["threadId"] == binding["thread_id"]
    assert injected["send"]["params"]["turnId"] == binding["native_turn_id"]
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
        assert not db_read(lab, "SELECT action_id FROM action WHERE kind IN ('reply','callback_error')")
        receive_no_reply_at_gate(lab, gate, connection=2)
    last = codex_head(observed, receipt, lambda body: body.get("observation_end_basis"), wait=True)
    assert ref(last) == ref(head) and not last["prompt_terminal"]
    batch = wait_original(observed, head, "unknown")
    assert batch["observation_end_basis"] == last["observation_end_basis"]
    assert last["native_start_evidence"] == batch["native_start_evidence"] == head["native_start_evidence"]
    assert last["pending_requests"] == batch["pending_requests"] == []
    [retained] = [row for row in details(observed, head["task_id"], "actions") if row["kind"] == "prompt"]
    assert retained == prompt
    assert observed.close() == 0
    methods = [message.get("method") for message in lab.peers.received("codex", connection=2)]
    assert methods[:2] == ["initialize", "initialized"]
    assert {"thread/read", "thread/turns/list"} <= set(methods[2:]) <= {
        "thread/read", "thread/turns/list", "thread/items/list",
    }
    assert_disconnected_wire(lab)
