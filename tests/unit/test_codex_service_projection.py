"""Verify Codex pending requests and token settlement at the shared MCP boundary."""

from hashlib import sha256
import json
from textwrap import dedent

import pytest

from chancery.common import fingerprint
from chancery.permissions.source import source_text
from chancery.tasks.codex import _inbound_evidence
from contract.mcp_cases import accepted, db_read, details, eventually, interaction_requests, pages, ref, refused
from peers.codex_frames import (
    FINAL_TEXT, THREAD_ID, TURN_ID, agent_message_steps, callback_step, completed_steps, frame, history_steps, initialize_steps,
    plan_codex_resume, resolved_step, terminal_turn, turn_steps, user_item,
)
from unit.codex_service_cases import (
    SECOND_TURN, answer_text, child_probe, delivered_answer, final_item, final_page, finish_turn, head_when, item_query, opening,
    hold_answer_until_receive, selected_turn, serve_codex, terminal_frame, wait_for_codex_retirement,
)


def wire_frames(lab, method, *, connection=1, direction="send"):
    return [event["message"] for event in lab.peers.events("codex", connection=connection)
            if event["event"] == direction and event["message"].get("method") == method]


def native_replies(lab, query, *, connection=1):
    return [event["message"] for event in lab.peers.events("codex", connection=connection)
            if event["event"] == "send" and "method" not in event["message"]
            and type(event["message"].get("id")) is type(query["id"]) and event["message"].get("id") == query["id"]]


def event_sha(method, message):
    return sha256(source_text(_inbound_evidence(method, message)).encode()).hexdigest()


def assert_single_prompt_and_no_control(lab, head, *, connection=1):
    actions = db_read(lab, """
        SELECT a.kind FROM action a JOIN operation o ON o.id=a.op
        WHERE o.operation_id=? AND a.kind NOT IN ('attach','configure','retire') ORDER BY a.id
    """, (head["operation_id"],))
    assert actions == [("prompt",)]
    assert len(wire_frames(lab, "turn/start", connection=connection, direction="recv")) == 1
    assert not wire_frames(lab, "turn/interrupt", connection=connection, direction="recv")


def assert_original_review(lab, mcp, head, pending, wire):
    [saved] = [row for row in interaction_requests(lab, head["task_id"]) if row["request_id"] == pending["request_id"]]
    assert ref(saved) == ref(head) and json.loads(saved["native_turn_id"]) == wire["params"]["turnId"]
    assert saved["connection_id"] == selected_turn(mcp, head)["connection_id"]
    assert saved["sha256"] == sha256(saved["body"]).hexdigest() and json.loads(saved["body"]) == wire
    assert type(json.loads(saved["rpc"])) is type(wire["id"]) and json.loads(saved["rpc"]) == wire["id"]
    args = {"task_id": head["task_id"], "request_id": pending["request_id"]}
    pointer = mcp.call("result", **args)
    page, text = pages(mcp, "result", **args)
    doc = json.loads(text)
    assert ref(pointer) == ref(page) == ref(head)
    assert pointer["review_sha256"] == pending["review_sha256"]
    assert page["snapshot_sha256"] == pointer["source_snapshot_sha256"] == pending["source_snapshot_sha256"]
    assert doc["binding"]["request_native_record_ref"] == f"receive:{saved['sequence']}:{saved['sha256']}"
    assert doc["request"]["params"] == wire["params"]
    assert doc["binding"]["connection_id"] == saved["connection_id"]
    return doc, saved


@pytest.mark.parametrize("early", (False, True), ids=("normal-receive", "buffered-before-binding"))
def test_codex_stores_identical_notifications_in_receive_order_and_reuses_a_retried_ref(lab, early):
    text, method = "左--右", "item/agentMessage/delta"
    item = final_item(text)
    delta_steps = [{"send": {"method": method, "params": {"threadId": THREAD_ID, "turnId": TURN_ID,
                   "itemId": item["id"], "delta": part}}} for part in ("左", "-", "-", "右")]
    turn = turn_steps()
    live = [*turn[:1], *delta_steps, *turn[1:]] if early else [*turn, *delta_steps]
    lab.peers.plan("codex", [*opening(lab), *history_steps(lab.workspace, items={TURN_ID: [[item]]}),
                            *live, *completed_steps(text=text)[-3:]])
    retries = lab.directory / "retried-evidence.jsonl"
    env = child_probe(lab, f"""
        from copy import deepcopy
        from json import dumps
        from pathlib import Path
        from chancery.tasks.modeb_controller import ModeBController

        record = ModeBController.codex_record
        prepare = ModeBController.prepare_delta_commit

        def witness(frame, saved, repeated):
            with Path({str(retries)!r}).open("a") as out:
                print(dumps([frame, saved, repeated]), file=out)

        def retry_record(self, evidence):
            saved = record(self, evidence)
            if evidence["method"] == {method!r}:
                witness(evidence["frame"], saved, record(self, deepcopy(evidence)))
            return saved

        def retry_delta_batch(self, evidence):
            accept = prepare(self, evidence)

            def retry():
                saved = accept()
                for frame, first, repeated in zip(evidence, saved, accept(), strict=True):
                    witness(frame["frame"], first, repeated)
                return saved

            return retry

        ModeBController.codex_record = retry_record
        ModeBController.prepare_delta_commit = retry_delta_batch
    """)
    mcp = serve_codex(lab, env=env)
    head = delivered_answer(mcp, accepted(mcp.dispatch("codex"), "codex"), text)
    incoming = wire_frames(lab, method)
    assert incoming == [step["send"] for step in delta_steps] and incoming[1] == incoming[2]
    observed = [json.loads(line) for line in retries.read_text().splitlines()]
    assert [frame_ for frame_, _, _ in observed] == incoming
    assert all(saved == repeated for _, saved, repeated in observed)
    sequences = [saved["seq"] for _, saved, _ in observed]
    assert sequences == list(range(sequences[0], sequences[0] + 4))
    assert head["progress"]["last_durable_seq"] >= sequences[-1]
    assert_single_prompt_and_no_control(lab, head)
    assert mcp.close() == 0


@pytest.mark.parametrize("committed", (False, True), ids=("before-commit", "after-commit"))
def test_codex_commits_early_links_with_the_binding_across_owner_exit(lab, committed):
    method = "item/agentMessage/delta"
    answer = final_item("--")
    twin = {"method": method, "params": {"threadId": THREAD_ID, "turnId": TURN_ID,
            "itemId": answer["id"], "delta": "-"}}
    other = twin | {"params": twin["params"] | {"turnId": SECOND_TURN}}
    start = turn_steps()
    lab.peers.plan("codex", [*opening(lab), start[0], {"send": twin}, {"send": twin}, {"send": other},
                            {"gate": "let-reply-go"}, *start[1:]])
    env = child_probe(lab, f"""
        import os
        from chancery.state.modeb_store import ModeBTransaction
        from chancery.tasks.modeb_controller import ModeBController

        bind, emit = ModeBTransaction.bind_turn, ModeBController.codex_event

        def cut_bind(self, op, native, config, **kwargs):
            result = bind(self, op, native, config, **kwargs)
            if native.native_turn_id is not None and not {committed!r}:
                os._exit(78)
            return result

        def cut_event(self, event):
            emit(self, event)
            if event.get("kind") == "turn_bound" and {committed!r}:
                os._exit(78)

        ModeBTransaction.bind_turn = cut_bind
        ModeBController.codex_event = cut_event
    """)
    owner = serve_codex(lab, env=env)
    receipt = accepted(owner.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "let-reply-go")
    assert wire_frames(lab, method) == [twin, twin, other]
    [written] = wire_frames(lab, "turn/start", direction="recv")
    history = [user_item(written["params"]["clientUserMessageId"]), answer]
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]],
                            items={TURN_ID: [history]}, other_process=True)], connection=2)
    lab.peers.release("codex", "let-reply-go")
    assert owner.process.wait(timeout=8) == 78
    [(turn_id, native_turn_id)] = db_read(lab, """
        SELECT b.turn_id,b.native_turn FROM turn b JOIN operation o ON o.id=b.op WHERE o.operation_id=?
    """, (receipt["operation_id"],))
    assert native_turn_id == (json.dumps(TURN_ID) if committed else None)
    reader = serve_codex(lab)
    head = delivered_answer(reader, receipt, "--")
    assert ref(head) == ref(receipt) | {"turn_id": turn_id}
    assert head["native_start_evidence"]["kind"] == "thread/turns/list"
    assert not wire_frames(lab, "turn/start", connection=2, direction="recv")
    assert_single_prompt_and_no_control(lab, head)
    assert reader.close() == 0


def assert_historical_file_scope(source, request, item):
    assert source["direction"] == "in" and source["method"] == "thread/items/list", "historical inbound source"
    assert (source["connection_id"], source["owner_epoch"]) == (request["connection_id"], request["owner_epoch"])
    assert (source["thread_id"], source["native_turn_id"]) == (request["thread_id"], request["native_turn_id"])
    entries = source["frame"]["result"]["data"]
    candidates = [entry for entry in entries if entry["item"]["id"] == item["id"]]
    assert len(candidates) == 1, "matching file item"
    [entry] = candidates
    assert entry["turnId"] == request["native_turn_id"], "matching native turn"
    assert entry.get("outputDeferred", False) is False and entry["item"]["type"] == "fileChange"
    assert entry["item"]["changes"] == item["changes"]


def assert_historical_callback_evidence(lab, mcp, head, entry, inbound, item):
    doc, request = assert_original_review(lab, mcp, head, entry, inbound)
    proof = doc["scope_native_record_ref"]
    assert doc["file_changes"] == item["changes"]
    assert proof["connection_id"] == request["connection_id"] and proof["owner_epoch"] == request["owner_epoch"]
    assert proof["native_turn_id"] == TURN_ID and proof["method"] == "thread/items/list"
    method = "thread/items/list"
    queries = wire_frames(lab, method, direction="recv")
    assert all(query["params"]["threadId"] == THREAD_ID and query["params"]["turnId"] == TURN_ID for query in queries)
    [(query, reply)] = [(query, reply) for query in queries for reply in native_replies(lab, query)
                        if event_sha(method, reply) == proof["sha256"]]
    assert_historical_file_scope(proof | {"direction": "in", "thread_id": THREAD_ID, "frame": reply},
                                 proof | {"thread_id": THREAD_ID}, item)
    return query, reply


@pytest.mark.parametrize(("invalid", "reason"), [
    ("local", "historical inbound source"), ("wrong-item", "matching file item"), ("wrong-turn", "matching native turn"),
])
def test_historical_file_scope_assertions_reject_wrong_source(invalid, reason):
    request = {"connection_id": "current", "owner_epoch": 1, "thread_id": THREAD_ID, "native_turn_id": TURN_ID}
    item = {"id": "wanted", "type": "fileChange", "changes": []}
    entry = {"turnId": TURN_ID, "item": dict(item)}
    source = request | {"direction": "in", "method": "thread/items/list",
                        "frame": {"id": 9, "result": {"data": [entry]}}}
    if invalid == "local":
        source["direction"] = "local"
    elif invalid == "wrong-item":
        entry["item"]["id"] = "other-item"
    else:
        entry["turnId"] = SECOND_TURN
    with pytest.raises(AssertionError, match=reason):
        assert_historical_file_scope(source, request, item)


@pytest.mark.parametrize("sample", ("command-request", "mcp-form-request", "live-file", "historical-file"))
def test_codex_deferred_approval_review_references_verified_native_scope(lab, sample):
    is_file = sample in ("live-file", "historical-file")
    request = callback_step("file-request" if is_file else sample, workspace=lab.workspace, rpc_id=37)
    native = request["send"]
    start = turn_steps()
    before_proof = {"gate": "before-approval-proof"}
    if is_file:
        file_step = callback_step("file-item-started", workspace=lab.workspace)
        item = file_step["send"]["params"]["item"]
        history_reply = {"send": {"result": {"data": [{"turnId": TURN_ID, "item": item}], "nextCursor": None}},
                         "reply_to": "file-scope"}
        query = {"recv": item_query(), "capture_id": "file-scope"}
        if sample == "historical-file":
            activity = [*start, request, request, query, before_proof, history_reply]
        else:
            activity = [start[0], request, request, before_proof, *start[1:], query, file_step, history_reply]
    else:
        activity = [start[0], request, request, before_proof, *start[1:]]
    lab.peers.plan("codex", [
        *opening(lab), *activity, {"gate": "after-approval"}, resolved_step(37), *finish_turn(lab),
    ])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    task = receipt["task_id"]
    lab.peers.wait_gate("codex", before_proof["gate"])
    assert wire_frames(lab, native["method"]) == [native, native]
    assert mcp.call("status", task_id=task)["pending_requests"] == []
    assert not interaction_requests(lab, task)
    lab.peers.release("codex", before_proof["gate"])
    lab.peers.wait_gate("codex", "after-approval")
    head = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = head["pending_requests"]
    if sample == "historical-file":
        assert_historical_callback_evidence(lab, mcp, head, pending, native, item)
    else:
        doc, _ = assert_original_review(lab, mcp, head, pending, native)
        if is_file:
            assert doc["file_changes"] == item["changes"]
    assert len(interaction_requests(lab, task)) == 1
    lab.peers.release("codex", "after-approval")
    assert ref(delivered_answer(mcp, receipt)) == ref(head)
    assert mcp.close() == 0
    assert_single_prompt_and_no_control(lab, head)
    assert [row["state"] for row in interaction_requests(lab, task)] == ["resolved"]


def test_codex_committed_approval_receipt_survives_scope_verification(lab):
    request = callback_step("file-request", workspace=lab.workspace, rpc_id="file-receipt")
    native = request["send"]
    item = callback_step("file-item-started", workspace=lab.workspace)["send"]["params"]["item"]
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), request, *history_steps(lab.workspace, items={TURN_ID: [[item]]}),
        {"gate": "review-ready"}, resolved_step(native["id"]), *finish_turn(lab),
    ])
    env = child_probe(lab, """
        from copy import deepcopy
        import json, os, time
        from pathlib import Path
        from chancery.tasks.modeb_controller import ModeBController as CodexController

        record = CodexController.codex_record
        directory = Path(os.environ["CHANCERY_TEST_RECEIPT_DIRECTORY"])
        initial = None

        def retry_record(self, evidence):
            global initial
            ref = record(self, evidence)
            if evidence["method"] != "item/fileChange/requestApproval":
                return ref
            if "pending_frame_sha256" in evidence and initial is None:
                initial = deepcopy(evidence)
                early_retry = record(self, deepcopy(initial))
                (directory / "first-receipt").write_text(json.dumps([ref, early_retry]))
                deadline = time.monotonic() + 15
                while not (directory / "release-receipt").exists():
                    assert time.monotonic() < deadline
                    time.sleep(.01)
            elif "pending_record_ref" in evidence:
                late_retry = record(self, deepcopy(initial))
                verified_retry = record(self, deepcopy(evidence))
                (directory / "verified-receipt").write_text(json.dumps([ref, late_retry, verified_retry]))
            return ref

        CodexController.codex_record = retry_record
    """) | {"CHANCERY_TEST_RECEIPT_DIRECTORY": str(lab.directory)}
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    task = receipt["task_id"]
    first_path = lab.directory / "first-receipt"
    try:
        eventually(first_path.exists, bool)
        first, early_retry = json.loads(first_path.read_text())
        assert first == early_retry
        assert first["pending_frame_sha256"] == fingerprint(_inbound_evidence(native["method"], native))
        assert not interaction_requests(lab, task)
    finally:
        (lab.directory / "release-receipt").touch()

    lab.peers.wait_gate("codex", "review-ready")
    head = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = head["pending_requests"]
    verified, late_retry, verified_retry = json.loads((lab.directory / "verified-receipt").read_text())
    assert first == late_retry and verified == verified_retry
    assert verified["seq"] == first["seq"] and verified["sha256"] != first["sha256"]
    assert verified["sha256"] == event_sha(native["method"], native)
    assert_historical_callback_evidence(lab, mcp, head, pending, native, item)
    lab.peers.release("codex", "review-ready")
    assert ref(delivered_answer(mcp, receipt)) == ref(head)
    assert_single_prompt_and_no_control(lab, head)
    assert mcp.close() == 0


@pytest.mark.parametrize("fault", ("rpc-type", "thread", "native-turn", "sequence", "missing-proof",
                                    "wrong-owner", "wrong-connection", "digest"))
def test_codex_refuses_to_publish_an_approval_without_its_exact_arrival(lab, fault):
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=37)
    start = turn_steps()
    lab.peers.plan("codex", [*opening(lab), start[0], request, *start[1:], {"gate": "hold-until-check"}])
    observed = lab.directory / "approval-publication"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.native import encode
        from chancery.native.codex.connection import CodexError
        from chancery.permissions.modeb import callback_frame
        from chancery.tasks.modeb_controller import ModeBController, _CodexModeB

        publish, capture = ModeBController._codex_callback, _CodexModeB._capture_verified_callback
        fault = {fault!r}
        witness = Path({str(observed)!r})

        def change_proof(self, packet, callback, turn, arrival, scope):
            if fault in ("sequence", "missing-proof", "wrong-owner", "wrong-connection", "digest"):
                arrival = dict(arrival)
                if fault == "sequence":
                    arrival["seq"] += 1
                elif fault == "missing-proof":
                    del arrival["pending_frame_sha256"]
                elif fault == "wrong-owner":
                    arrival["owner_epoch"] += 1
                elif fault == "wrong-connection":
                    arrival["connection_id"] = "another-connection"
                else:
                    arrival["pending_frame_sha256"] = "0" * 64
            try:
                return capture(self, packet, callback, turn, arrival, scope)
            except CodexError as error:
                witness.write_text(error.code)
                raise

        def change_raw(self, projection, seq, event, raw):
            frame = callback_frame(raw)
            if fault == "rpc-type":
                frame["id"] = str(frame["id"])
            elif fault == "thread":
                frame["params"]["threadId"] += "-wrong"
            elif fault == "native-turn":
                frame["params"]["turnId"] += "-wrong"
            result = publish(self, projection, seq, event, encode(frame))
            witness.write_text("checked")
            return result

        _CodexModeB._capture_verified_callback = change_proof
        ModeBController._codex_callback = change_raw
    """)
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    expected = "checked" if fault in ("rpc-type", "thread", "native-turn") else "audit_unavailable"
    assert eventually(lambda: observed.read_text() if observed.exists() else "", bool) == expected
    task = receipt["task_id"]
    assert mcp.call("status", task_id=task)["pending_requests"] == []
    assert not interaction_requests(lab, task)
    assert wire_frames(lab, request["send"]["method"]) == [request["send"]]
    assert_single_prompt_and_no_control(lab, receipt)
    assert mcp.close() == 0


@pytest.mark.parametrize("late_copy", (False, True), ids=("cursor-page-two", "reject-late-copy"))
def test_codex_file_scope_requires_the_consumed_history_page(lab, late_copy):
    request = callback_step("file-request", workspace=lab.workspace, rpc_id=37)
    item = callback_step("file-item-started", workspace=lab.workspace)["send"]["params"]["item"]
    page = {"result": {"data": [{"turnId": TURN_ID, "item": item}], "nextCursor": None}}
    marker, cursor = 1800000000123, "more-file-history"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), request,
        {"recv": item_query(), "capture_id": "first"},
        {"reply_to": "first", "send": {"result": {"data": [], "nextCursor": cursor}}},
        {"recv": item_query() | {"params": item_query()["params"] | {"cursor": cursor}}, "capture_id": "second"},
        *([{"reply_to": "first", "send": page | {"emittedAtMs": marker}}] if late_copy else []),
        {"reply_to": "second", "send": page}, {"gate": "file-proof"}, resolved_step(37), *finish_turn(lab)])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "file-proof")
    head = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = head["pending_requests"]
    query, selected = assert_historical_callback_evidence(lab, mcp, head, pending, request["send"], item)
    assert query["params"]["cursor"] == cursor
    [first, second] = wire_frames(lab, "thread/items/list", direction="recv")
    assert query == second and "cursor" not in first["params"]
    if late_copy:
        [_, duplicate] = native_replies(lab, first)
        assert duplicate["emittedAtMs"] == marker and duplicate["result"] == selected["result"]
        assert duplicate["id"] != selected["id"]
    lab.peers.release("codex", "file-proof")
    delivered_answer(mcp, receipt)
    assert_single_prompt_and_no_control(lab, head)
    assert mcp.close() == 0


def test_codex_rejects_command_changed_before_the_approval_record_is_committed(lab):
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=37)
    start = turn_steps()
    outcome = lab.directory / "changed-approval-outcome"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.native.codex.callbacks import decode_callback
        from chancery.tasks.modeb_controller import ModeBController

        record, emit = ModeBController.codex_record, ModeBController.codex_event

        def change_scope(self, evidence):
            if "pending_record_ref" in evidence:
                evidence["frame"]["params"]["command"] = "offline altered approval scope"
                evidence["scope_sha256"] = decode_callback(evidence["method"], evidence["frame"]["params"], None).scope_sha256
            return record(self, evidence)

        def witness(self, event):
            result = emit(self, event)
            if event.get("kind") == "callback":
                Path({str(outcome)!r}).touch()
            return result

        ModeBController.codex_record = change_scope
        ModeBController.codex_event = witness
    """)
    lab.peers.plan("codex", [*opening(lab), start[0], request, *start[1:], {"gate": "hold-after-proof"}])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    eventually(outcome.exists, bool)
    assert mcp.call("status", task_id=receipt["task_id"])["pending_requests"] == []
    assert not interaction_requests(lab, receipt["task_id"])
    assert wire_frames(lab, request["send"]["method"]) == [request["send"]]
    assert_single_prompt_and_no_control(lab, receipt)
    assert mcp.close() == 0


@pytest.mark.parametrize("sample", ("command-request", "file-request"))
def test_codex_early_replay_of_written_reply_is_persisted_as_unrespondable(lab, sample):
    request = callback_step(sample, workspace=lab.workspace, rpc_id=37)
    start = turn_steps()
    history = []
    if sample == "file-request":
        item = callback_step("file-item-started", workspace=lab.workspace)["send"]["params"]["item"]
        history = history_steps(lab.workspace, items={TURN_ID: [[item]]})
    duplicate = {"gate": "duplicate-after-reply"}
    lab.peers.plan("codex", [*opening(lab), start[0], request, *start[1:], *history, {"recv": {"id": 37}},
                            duplicate, request, {"gate": "duplicate-received"}, resolved_step(37), *finish_turn(lab)])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    original = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = original["pending_requests"]
    _, saved = assert_original_review(lab, mcp, original, pending, request["send"])
    args = {"task_id": receipt["task_id"], "request_id": pending["request_id"],
            "review_sha256": pending["review_sha256"], "source_snapshot_sha256": pending["source_snapshot_sha256"]}
    choice = {"action": "accept", "content": {}} if sample == "file-request" else {
        "option_id": next(option["option_id"] for option in pending["options"] if option["respondable"])}
    sent = mcp.call("respond", **(args | choice))
    assert sent.get("write_status") == "written" and ref(sent) == ref(original), sent
    lab.peers.release("codex", duplicate["gate"])
    lab.peers.wait_gate("codex", "duplicate-received")
    head = head_when(mcp, receipt, lambda row: row.get("pending_requests") == [])
    assert ref(head) == ref(original)
    rejected = mcp.call("respond", **(args | choice))
    refused(rejected, "action_already_recorded")
    [current] = interaction_requests(lab, receipt["task_id"])
    assert current["sha256"] == saved["sha256"] and current["request_id"] == saved["request_id"]
    lab.peers.release("codex", "duplicate-received")
    delivered_answer(mcp, receipt)
    assert len([message for message in lab.peers.received("codex") if "method" not in message]) == 1
    assert mcp.close() == 0


@pytest.mark.parametrize("source", ("live", "terminal", "history", "opening-reply"))
def test_codex_retains_late_updates_for_known_items_without_republishing_answer(lab, source):
    file_step = callback_step("file-item-started", workspace=lab.workspace)
    item = file_step["send"]["params"]["item"]
    commentary = final_item("offline commentary") | {"id": "known-offline-comment", "phase": "commentary"}
    start, terminal, history = turn_steps(), terminal_turn(), [final_item(FINAL_TEXT)]
    active = []
    if source == "opening-reply":
        start[1]["send"]["result"]["turn"].update(itemsView="summary", items=[item, commentary])
    elif source == "terminal":
        terminal.update(itemsView="summary", items=[item, commentary])
    elif source == "history":
        history.extend((item, commentary))
    else:
        active = [file_step, agent_message_steps(item_id=commentary["id"], phase="commentary")[0]]
    delta_method, file_method = "item/agentMessage/delta", "item/fileChange/patchUpdated"
    delta = {"method": delta_method, "params": {
        "threadId": THREAD_ID, "turnId": TURN_ID, "itemId": commentary["id"], "delta": "late-evidence",
    }}
    patch = {"method": file_method, "params": {
        "threadId": THREAD_ID, "turnId": TURN_ID, "itemId": item["id"], "changes": item["changes"],
    }}
    unknown = {**delta, "params": {**delta["params"], "itemId": "unknown-offline-item"}}
    routed = lab.directory / "late-input-routed"
    returned = lab.directory / "late-references.jsonl"
    env = child_probe(lab, dedent("""
        from json import dumps
        from os import environ
        from pathlib import Path
        from chancery.tasks.codex import CodexDriver
        from chancery.tasks.modeb_controller import ModeBController as CodexController

        route = CodexDriver._route
        record = CodexController.codex_record

        def witness(self, packet):
            route(self, packet)
            if packet.message.get("params", {}).get("itemId") == "unknown-offline-item":
                Path(environ["CHANCERY_TEST_LATE_ROUTED"]).touch()

        def witness_record(self, evidence):
            reference = record(self, evidence)
            params = evidence["frame"].get("params", {})
            if evidence["direction"] == "in" and (
                evidence["method"] == "item/fileChange/patchUpdated" or params.get("delta") == "late-evidence"
            ):
                with Path(environ["CHANCERY_TEST_LATE_REFS"]).open("a", encoding="utf-8") as output:
                    print(dumps(reference), file=output)
            return reference

        CodexDriver._route = witness
        CodexController.codex_record = witness_record
    """) + hold_answer_until_receive(unknown)) | {
        "CHANCERY_TEST_LATE_ROUTED": str(routed), "CHANCERY_TEST_LATE_REFS": str(returned),
    }
    lab.peers.plan("codex", [
        *opening(lab), *start, *active, *history_steps(lab.workspace, items={TURN_ID: [history]}),
        terminal_frame(terminal), {"gate": "answer-delivered"},
        *({"send": packet} for packet in (delta, delta, patch, patch, unknown)),
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head = delivered_answer(mcp, receipt)
    original = mcp.call("result", task_id=head["task_id"], turn_id=head["turn_id"])
    if source == "opening-reply":
        [requested] = wire_frames(lab, "turn/start", direction="recv")
        [response] = native_replies(lab, requested)
        assert response["result"]["turn"]["items"] == [item, commentary]
    lab.peers.release("codex", "answer-delivered")
    eventually(routed.exists, bool)
    received = [row["message"] for row in lab.peers.events("codex")
                if row["event"] == "send" and row["message"] in (delta, patch, unknown)]
    assert received == [delta, delta, patch, patch, unknown]
    observed = [json.loads(line) for line in returned.read_text().splitlines()]
    sequences = [row["seq"] for row in observed]
    assert sequences == list(range(sequences[0], sequences[0] + len(received)))
    assert len(sequences) == len(received)
    after = mcp.call("result", task_id=head["task_id"], turn_id=head["turn_id"])
    assert after["snapshot_sha256"] == original["snapshot_sha256"] and after["text"] == original["text"]
    assert_single_prompt_and_no_control(lab, head)
    assert mcp.close() == 0


@pytest.mark.parametrize(("two_turns", "delivered_before_exit", "before_history", "second_reply"), (
    pytest.param(False, False, False, False, id="single-before-answer"),
    pytest.param(True, False, False, False, id="dual-after-first-answer"),
    pytest.param(True, True, False, False, id="dual-first-delivered-before-exit"),
    pytest.param(True, False, True, False, id="dual-updates-before-history"),
    pytest.param(True, True, True, False, id="dual-first-delivered-updates-before-history"),
    pytest.param(True, True, True, True, id="dual-later-opening-reply-is-not-a-binding"),
))
def test_codex_restores_opening_reply_items_on_a_new_observer(lab, two_turns, delivered_before_exit, before_history,
                                                            second_reply):
    file = callback_step("file-item-started", workspace=lab.workspace)["send"]["params"]["item"]
    agent = final_item("only in the start reply") | {"id": "original-commentary", "phase": "commentary"}
    start = turn_steps()
    start[1]["send"]["result"]["turn"].update(itemsView="summary", items=[file, agent])
    if second_reply:
        duplicate = start[1]["send"]["result"]["turn"] | {"items": [file | {"id": "unknown-after-reopen"}]}
        start.append({"reply_to": "turn", "send": {"result": {"turn": duplicate}}})
    first_text, second_text = "first recovered body", "second recovered body"
    complete_a = [terminal_frame(terminal_turn()), {"recv": item_query(), "capture_id": "answer-first"}]
    if two_turns or delivered_before_exit:
        complete_a += [{"reply_to": "answer-first", "send": final_page(first_text)}]
    lab.peers.plan("codex", [*opening(lab), *start, *complete_a, {"gate": "owner-first"}, {"exit": 0}])
    writer = serve_codex(lab)
    receipt = accepted(writer.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "owner-first")
    [query] = wire_frames(lab, "turn/start", direction="recv")
    responses = native_replies(lab, query)
    assert responses[0]["result"]["turn"]["items"] == [file, agent]
    assert len(responses) == (2 if second_reply else 1)
    first = head_when(writer, receipt, lambda row: row["prompt_terminal"] and row["final"] is (two_turns or delivered_before_exit))
    first_turn = selected_turn(writer, first)
    assert first_turn["native_turn_id"] == TURN_ID
    if two_turns:
        lab.peers.release("codex", "owner-first")
        # Admit the second turn only after the first answer is verified.
        plan_codex_resume(lab, [*turn_steps(turn_id=SECOND_TURN, label="second"), terminal_frame(terminal_turn(SECOND_TURN)),
                                {"recv": item_query(SECOND_TURN)}, {"gate": "owner-second"}])
        wait_for_codex_retirement(lab, first["task_id"])
        last = accepted(writer.call("followup", task_id=first["task_id"], request_key="observer-followup",
                                    instruction="second offline turn"), "codex")
        lab.peers.wait_gate("codex", "owner-second", connection=2)
        last = head_when(writer, last, lambda row: row["prompt_terminal"] and not row["final"])
    else:
        last = first
    assert writer.kill() < 0

    held = SECOND_TURN if two_turns else TURN_ID
    connection = 3 if two_turns else 2
    expected = second_text if two_turns else first_text
    body = {"threadId": THREAD_ID, "turnId": TURN_ID}
    patch = {"method": "item/fileChange/patchUpdated", "params": body | {"itemId": file["id"], "changes": file["changes"]}}
    delta = {"method": "item/agentMessage/delta", "params": body | {"itemId": agent["id"], "delta": "offline update"}}
    unknown = patch | {"params": patch["params"] | {"itemId": "unknown-after-reopen"}}
    updates = [{"send": packet} for packet in (patch, patch, delta, unknown)]
    history = history_steps(lab.workspace, turns=[[terminal_turn(held)]])
    lab.peers.plan("codex", [*initialize_steps(), *history[:1], *([] if not before_history else updates), *history[1:],
        {"recv": item_query(held), "capture_id": "held-answer"}, *([] if before_history else updates),
        {"gate": "observer-answer-held"}, {"reply_to": "held-answer", "send": final_page(expected, held)}], connection=connection)
    observer = serve_codex(lab)
    lab.peers.wait_gate("codex", "observer-answer-held", connection=connection)
    if two_turns:
        assert answer_text(observer, first) == first_text and selected_turn(observer, first) == first_turn | {"current": False}
    assert [row["message"] for row in lab.peers.events("codex", connection=connection)
            if row["event"] == "send" and row["message"].get("method") in (patch["method"], delta["method"])] == [patch, patch, delta, unknown]
    lab.peers.release("codex", "observer-answer-held", connection=connection)
    assert ref(delivered_answer(observer, last, expected, native_turn=held)) == ref(last)
    assert not wire_frames(lab, "turn/start", connection=connection, direction="recv")
    assert all(row["params"]["turnId"] == held for row in wire_frames(lab, "thread/items/list", connection=connection, direction="recv"))
    assert observer.close() == 0


def test_codex_observation_locally_degrades_for_invalid_evidence_json(lab):
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=37)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), request, {"gate": "original-review"}, *finish_turn(lab)])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    original = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = original["pending_requests"]
    doc, _ = assert_original_review(lab, mcp, original, pending, request["send"])
    snapshot = lab.root / "store" / "permissions" / pending["request_id"] / f"{pending['source_snapshot_sha256']}.json"
    raw = snapshot.read_bytes()
    try:
        snapshot.write_bytes(b"[]")
        failed = mcp.call("result", task_id=original["task_id"], request_id=pending["request_id"])
        refused(failed, "source_unavailable")
        assert failed["request_id"] == pending["request_id"]
        assert ref(mcp.call("status", task_id=original["task_id"])) == ref(original)
        assert not any("method" not in row for row in lab.peers.received("codex"))
    finally:
        snapshot.write_bytes(raw)
    assert assert_original_review(lab, mcp, original, pending, request["send"])[0] == doc
    lab.peers.release("codex", "original-review")
    delivered_answer(mcp, receipt)
    assert_single_prompt_and_no_control(lab, original)
    assert mcp.close() == 0


@pytest.mark.parametrize("cut", ("early-close", "file-terminal", "file-close", "early-eof", "repeat-rpc"))
def test_codex_retains_both_arrivals_before_binding_scope_or_rpc_consumption(lab, cut):
    start, close = turn_steps(), resolved_step(37)
    finish = finish_turn(lab)
    if cut == "early-close":
        request = callback_step("command-request", workspace=lab.workspace, rpc_id=37)
        twin = close
        steps = [start[0], request, twin, twin, *start[1:]]
    elif cut == "repeat-rpc":
        twin = start[1]
        steps = [*start[:2], twin, *start[2:]]
    elif cut == "early-eof":
        twin = agent_message_steps(text="--")[1]
        steps, finish = [start[0], twin, twin, {"gate": "cut-before-ack"}], []
    else:
        twin = callback_step("file-request", workspace=lab.workspace, rpc_id=37)
        twin["send"]["params"]["opaqueEvidence"] = "OFFLINE_UNPROVED_FILE_SCOPE"
        steps = [*start, twin, twin, {"recv": item_query(), "capture_id": "withheld-scope"}]
        if cut == "file-close":
            steps += [close, {"gate": "before-terminal"}]
    method = twin["send"].get("method", "turn/start")
    refs_path = lab.directory / "receive-refs.jsonl"
    env = child_probe(lab, f"""
        import json
        from pathlib import Path
        from chancery.tasks.modeb_controller import ModeBController

        record = ModeBController.codex_record

        def witness(self, evidence):
            ref = record(self, evidence)
            if evidence["direction"] == "in" and evidence["method"] == {method!r}:
                with Path({str(refs_path)!r}).open("a") as output:
                    print(json.dumps([evidence["frame"], ref]), file=output)
            return ref

        ModeBController.codex_record = witness
    """)
    lab.peers.plan("codex", [*opening(lab), *steps, *finish])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    if cut == "file-close":
        lab.peers.wait_gate("codex", "before-terminal")
        active = head_when(mcp, receipt, lambda row: row["native_start_evidence"])
        assert not active["prompt_terminal"] and active["pending_requests"] == []
        lab.peers.release("codex", "before-terminal")
    if cut == "early-eof":
        lab.peers.wait_gate("codex", "cut-before-ack")
        original = head_when(mcp, receipt, lambda row: row["write_status"] == "written")
        observations = eventually(lambda: refs_path.read_text().splitlines() if refs_path.exists() else [],
                                  lambda rows: len(rows) == 2)
        assert original["native_start_evidence"] is None and not original["prompt_terminal"]
        assert mcp.kill() < 0
        [written] = wire_frames(lab, "turn/start", direction="recv")
        history = [user_item(written["params"]["clientUserMessageId"]), final_item("--")]
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]],
                                items={TURN_ID: [history]}, other_process=True)], connection=2)
        mcp = serve_codex(lab)
        head = delivered_answer(mcp, receipt, "--")
        assert ref(head) == ref(original) and not wire_frames(lab, "turn/start", connection=2, direction="recv")
        assert refs_path.read_text().splitlines() == observations
    else:
        head = delivered_answer(mcp, receipt)
    assert head["pending_requests"] == []
    expected = twin["send"]
    if cut == "repeat-rpc":
        [written] = wire_frames(lab, "turn/start", direction="recv")
        expected = expected | {"id": written["id"]}
    assert [row["message"] for row in lab.peers.events("codex")
            if row["event"] == "send" and row["message"] == expected] == [expected, expected]
    observed = [json.loads(row) for row in refs_path.read_text().splitlines()]
    [first, second] = [entry[1] for entry in observed]
    assert second["seq"] == first["seq"] + 1
    if cut.startswith("file-"):
        assert all(entry[0]["params"]["payloadOmitted"] for entry in observed)
        assert all(entry[1]["pending_frame_sha256"] == fingerprint(_inbound_evidence(method, expected)) for entry in observed)
    else:
        assert [entry[0] for entry in observed] == [expected, expected]
    rows = interaction_requests(lab, head["task_id"])
    if cut == "early-close":
        [request_row] = rows
        assert request_row["state"] == "resolved" and json.loads(request_row["rpc"]) == 37
        assert json.loads(request_row["binding"])["native_resolution_sha256"] == event_sha(method, expected)
    else:
        assert not rows
    assert_single_prompt_and_no_control(lab, head)
    assert mcp.close() == 0


def test_codex_same_request_withdrawal_removes_pending_review(lab):
    item = callback_step("command-item-started", workspace=lab.workspace)
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=0)
    malformed = callback_step("command-request", workspace=lab.workspace, rpc_id=0)
    malformed["send"]["params"]["availableDecisions"] = "offline malformed decisions"
    malformed["fault"] = "malformed-repeat-of-original-request"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), item, request, {"gate": "review-published"},
                            malformed, {"gate": "withdrawal-published"}, *finish_turn(lab)])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    before = head_when(mcp, receipt, lambda row: row["state"] == "waiting_for_approval")
    [pending] = before["pending_requests"]
    _, original = assert_original_review(lab, mcp, before, pending, request["send"])
    choice = next(option["option_id"] for option in pending["options"] if option["respondable"])
    lab.peers.release("codex", "review-published")
    after = head_when(mcp, receipt, lambda row: row.get("pending_requests") == [])
    assert ref(after) == ref(before) and not after["prompt_terminal"]
    [withdrawn] = interaction_requests(lab, receipt["task_id"])
    assert withdrawn["state"] == "unobservable" and withdrawn["sha256"] == original["sha256"]
    assert json.loads(withdrawn["rpc"]) == 0 and type(json.loads(withdrawn["rpc"])) is int
    reply = mcp.call("respond", task_id=before["task_id"], request_id=pending["request_id"], option_id=choice,
                     review_sha256=pending["review_sha256"], source_snapshot_sha256=pending["source_snapshot_sha256"])
    refused(reply, "binding_mismatch")
    assert ref(reply) == ref(before)
    lab.peers.release("codex", "withdrawal-published")
    delivered_answer(mcp, receipt)
    assert all("method" in message for message in lab.peers.received("codex"))
    assert mcp.close() == 0


@pytest.mark.parametrize("last_snapshot", [False, True], ids=["last-missing", "last-observed"])
def test_codex_cumulative_usage_needs_a_proved_turn_boundary(lab, last_snapshot):
    first_updates = ("usage-first", "usage-first-final", "usage-first-final") if last_snapshot else ("usage-first",)
    next_text = "second accounting answer"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab, usage=first_updates),
                            {"gate": "retire-first-accounting"}, {"exit": 0}])
    plan_codex_resume(lab, [*turn_steps(turn_id=SECOND_TURN, label="accounting-next"),
        *finish_turn(lab, next_text, turn_id=SECOND_TURN, usage=("usage-second", "usage-second"))])
    mcp = serve_codex(lab)
    first = delivered_answer(mcp, accepted(mcp.dispatch("codex"), "codex"))
    lab.peers.release("codex", "retire-first-accounting")
    wait_for_codex_retirement(lab, first["task_id"])
    receipt = accepted(mcp.call("followup", task_id=first["task_id"], request_key="accounting-next",
                                instruction="continue the accounting test"), "codex")
    second = delivered_answer(mcp, receipt, next_text, native_turn=SECOND_TURN)
    method = "thread/tokenUsage/updated"
    for head, updates, native_turn, connection in (
        (first, first_updates, TURN_ID, 1), (second, ("usage-second", "usage-second"), SECOND_TURN, 2),
    ):
        wire = wire_frames(lab, method, connection=connection)
        assert wire == [frame(name, turn_id=native_turn) for name in updates]
        units = details(mcp, head["task_id"], "usage", turn_id=head["turn_id"])["units"]
        if head == first or last_snapshot:
            [unit] = units
            assert unit["basis"]["turn_id"] == head["turn_id"]
            proof = unit["basis"]["evidence"]["source_ref"]
            assert (proof["thread_id"], proof["native_turn_id"]) == (THREAD_ID, native_turn)
            assert {row["sha256"] for row in proof["updates"]} <= {event_sha(method, event) for event in wire}
    first_usage = details(mcp, first["task_id"], "usage", turn_id=first["turn_id"])
    second_usage = details(mcp, second["task_id"], "usage", turn_id=second["turn_id"])
    assert first_usage["parts"]["total_tokens"] == (41_627 if last_snapshot else 20_731)
    if last_snapshot:
        assert second_usage["parts"]["total_tokens"] == 27_109
    else:
        assert not second_usage["units"] and second_usage["state"] == "unknown"
        assert [row["basis"]["evidence"]["reason"] for row in second_usage["scans"]] == ["usage_cross_turn_delta_unattributed"]
    assert mcp.close() == 0
