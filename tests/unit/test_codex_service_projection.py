"""Verify Codex pending requests and token settlement at the shared MCP boundary."""

from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from textwrap import dedent

import pytest

from chancery.common import fingerprint
from contract.mcp_cases import accepted, codex_evidence_rows, db_read, details, eventually, pages, ref, refused, retired
from peers.codex_frames import (
    FINAL_TEXT, THREAD_ID, TURN_ID, agent_message_steps, callback_step, completed_steps, frame, history_steps, initialize_steps,
    plan_codex_resume, resolved_step, terminal_turn, turn_steps, user_item,
)
from unit.codex_service_cases import (
    SECOND_TURN, answer_text, child_probe, delivered_answer, final_item, final_page, finish_turn, head_when, item_query, opening,
    hold_answer_until_receive, report_usage, selected_turn, serve_codex, terminal_frame, wait_for_codex_retirement,
    wait_for_due_answer_probes,
)


@pytest.mark.parametrize("early", (False, True), ids=("normal-receive", "buffered-before-binding"))
def test_codex_stores_identical_notifications_in_receive_order_and_reuses_a_retried_ref(lab, early):
    text = "左--右"
    method = "item/agentMessage/delta"
    item = final_item(text)
    delta_steps = [
        {"send": {"method": method, "params": {
            "threadId": THREAD_ID, "turnId": TURN_ID, "itemId": item["id"], "delta": part,
        }, "emittedAtMs": 1795422538000}}
        for part in ("左", "-", "-", "右")
    ]
    turn = turn_steps()
    live = [*turn[:1], *delta_steps, *turn[1:]] if early else [*turn, *delta_steps]
    lab.peers.plan("codex", [
        *opening(lab), *history_steps(lab.workspace, items={TURN_ID: [[item]]}), *live,
        *completed_steps(text=text)[-3:],
    ])
    retries = lab.directory / "retried-evidence.jsonl"
    env = child_probe(lab, r"""
        from copy import deepcopy
        import json
        from os import environ
        from pathlib import Path
        from chancery.tasks.codex_controller import CodexController

        record = CodexController.record
        prepare_batch = CodexController.prepare_delta_commit

        def save_refs(original, repeated):
            with Path(environ["CHANCERY_TEST_RECEIVE_REFS"]).open("a", encoding="utf-8") as output:
                print(json.dumps([original, repeated]), file=output)

        def retry_record(self, evidence):
            ref = record(self, evidence)
            if evidence["method"] == "item/agentMessage/delta":
                # Submit the already committed native record again to model a lost return.
                repeated = record(self, deepcopy(evidence))
                save_refs(ref, repeated)
            return ref

        def retry_batch(self, frames):
            commit = prepare_batch(self, frames)

            def persist():
                refs = commit()
                for original, repeated in zip(refs, commit(), strict=True):
                    save_refs(original, repeated)
                return refs

            return persist

        CodexController.record = retry_record
        CodexController.prepare_delta_commit = retry_batch
    """) | {"CHANCERY_TEST_RECEIVE_REFS": str(retries)}
    mcp = serve_codex(lab, env=env)
    head = delivered_answer(mcp, accepted(mcp.dispatch("codex"), "codex"), text)
    connection = selected_turn(mcp, head)["connection_id"]
    assert mcp.close() == 0
    incoming = [event["message"] for event in lab.peers.events("codex")
                if event["event"] == "send" and event["message"].get("method") == method]
    assert incoming == [step["send"] for step in delta_steps] and incoming[1] == incoming[2]

    records = db_read(lab, """
        SELECT event_id, payload, bytes, sha256 FROM codex_evidence
        WHERE task_id=? AND connection_id=? AND kind='native_record'
          AND json_extract(CAST(payload AS TEXT),'$.method')=?
        ORDER BY event_id
    """, (head["task_id"], connection, method))
    evidence = [json.loads(payload) for _, payload, _, _ in records]
    assert "".join(row["frame"]["params"]["delta"] for row in evidence) == text
    assert [row["frame"] for row in evidence] == incoming
    assert [row["turn_id"] for row in evidence] == [None if early else head["turn_id"]] * len(incoming)
    assert all(len(payload) == size and sha256(payload).hexdigest() == digest for _, payload, size, digest in records)
    submitted = [json.loads(line) for line in retries.read_text().splitlines()]
    assert [original["event_id"] for original, _ in submitted] == [record[0] for record in records]
    assert all(original == repeated for original, repeated in submitted)
    sequence = [row["receive_seq"] for row in evidence]
    assert sequence == list(range(sequence[0], sequence[0] + len(incoming)))
    [(reply_event, reply_payload)] = db_read(lab, """
        SELECT event_id,payload FROM codex_evidence
        WHERE operation_id=? AND kind='native_record'
          AND json_extract(CAST(payload AS TEXT),'$.method')='turn/start'
          AND json_extract(CAST(payload AS TEXT),'$.direction')='in'
    """, (head["operation_id"],))
    assert (reply_event > records[-1][0]) is early
    assert (json.loads(reply_payload)["receive_seq"] > sequence[-1]) is early
    associations = db_read(lab, """
        SELECT event_id,payload FROM codex_evidence
        WHERE task_id=? AND operation_id=? AND turn_id=? AND kind='native_record_bound'
        ORDER BY event_id
    """, (head["task_id"], head["operation_id"], head["turn_id"]))
    assert [json.loads(payload)["native_record_ref"] for _, payload in associations] == (
        [original for original, _ in submitted] if early else []
    )
    assert all(event_id > reply_event and json.loads(payload)["native_turn_id"] == TURN_ID
               for event_id, payload in associations)
    assert_single_prompt_and_no_control(lab, head)


def assert_single_prompt_and_no_control(lab, head, *, prior_reply=False):
    assert db_read(lab, "SELECT kind FROM codex_action WHERE task_id=? ORDER BY rowid", (head["task_id"],)) == (
        [("prompt",), ("reply",)] if prior_reply else [("prompt",)]
    )
    assert db_read(lab, """
        SELECT kind FROM codex_evidence WHERE task_id=? AND kind IN ('turn_bound','terminal','answer')
        ORDER BY event_id
    """, (head["task_id"],)) == [("turn_bound",), ("terminal",), ("answer",)]
    wire = lab.peers.received("codex")
    assert sum(packet.get("method") == "turn/start" for packet in wire) == 1
    assert {packet.get("method") for packet in wire} <= {
        "initialize", "initialized", "thread/start", "thread/read", "turn/start", "thread/items/list",
    }


def native_arrivals(lab, task, method):
    rows = codex_evidence_rows(lab, """
        task_id=? AND kind='native_record' AND (body_id IS NOT NULL OR json_extract(payload,'$.method')=?)
    """, (task, method))
    return [(row["event_id"], row["payload"]) for row in rows
            if (raw := json.loads(row["payload"])).get("method") == method
            and raw.get("direction") == "in" and "capture_native_record_ref" not in raw]


def evidence_ref(event_id, payload):
    return {"source": "codex_app_server", "event_id": event_id, "byte_length": len(payload),
            "sha256": sha256(payload).hexdigest()}


def evidence_payload(lab, task, reference):
    [row] = codex_evidence_rows(lab, "task_id=? AND event_id=?", (task, reference["event_id"]))
    payload = row["payload"]
    assert evidence_ref(reference["event_id"], payload) == reference
    return json.loads(payload)


def current_item_links(lab, task, turn_id):
    from chancery.tasks.codex_evidence import current_codex_record_bindings

    with sqlite3.connect(lab.root / "store/state.sqlite3") as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        return list(current_codex_record_bindings(db, task, turn_id))


@pytest.mark.parametrize("committed", (False, True), ids=("before-commit", "after-commit"))
def test_codex_commits_early_links_with_the_binding_across_owner_exit(lab, committed):
    method = "item/agentMessage/delta"
    answer = final_item("--")
    twin = {"method": method, "params": {
        "threadId": THREAD_ID, "turnId": TURN_ID, "itemId": answer["id"], "delta": "-",
    }}
    other = {**twin, "params": {**twin["params"], "turnId": SECOND_TURN}}
    start = turn_steps()
    lab.peers.plan("codex", [
        *opening(lab), start[0], {"send": twin}, {"send": twin}, {"send": other},
        {"gate": "let-reply-go"}, *start[1:], {"gate": "hold-old-connection"},
    ])
    env = child_probe(lab, """
        import os
        from chancery.tasks import codex_projection
        from chancery.tasks.codex_controller import CodexController

        emit = CodexController.emit
        project_item_bindings = codex_projection.project_item_bindings

        def exit_after_binding(self, event):
            reference = emit(self, event)
            if event.get("kind") == "turn_bound" and reference is not None:
                os._exit(78)
            return reference

        def exit_during_binding(db, row, event, raw, plan=None):
            links = project_item_bindings(db, row, event, raw, plan)
            if row["kind"] == "turn_bound":
                os._exit(78 if len(links) == 2 else 79)
            return links

        if os.environ["CHANCERY_TEST_CUT_AFTER_COMMIT"] == "1":
            CodexController.emit = exit_after_binding
        else:
            codex_projection.project_item_bindings = exit_during_binding
    """) | {"CHANCERY_TEST_CUT_AFTER_COMMIT": str(int(committed))}
    owner = serve_codex(lab, env=env)
    receipt = accepted(owner.dispatch("codex"), "codex")
    task, operation = receipt["task_id"], receipt["operation_id"]
    lab.peers.wait_gate("codex", "let-reply-go")
    wire = [event["message"] for event in lab.peers.events("codex", connection=1)
            if event["event"] == "send" and event["message"].get("method") == method]
    assert wire == [twin, twin, other]
    [written] = lab.peers.received("codex", method="turn/start")
    history_items = [user_item(written["params"]["clientUserMessageId"]), answer]
    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [history_items]}, other_process=True),
    ], connection=2)
    lab.peers.release("codex", "let-reply-go")
    assert owner.process.wait(timeout=8) == 78
    originals = native_arrivals(lab, task, method)
    assert [json.loads(payload)["frame"] for _, payload in originals] == wire
    assert all(json.loads(payload)["turn_id"] is None for _, payload in originals)
    references = [evidence_ref(*record) for record in originals]
    [(turn_id, native_turn_id)] = db_read(lab, """
        SELECT turn_id,native_turn_id FROM codex_task_turn WHERE task_id=? AND operation_id=?
    """, (task, operation))
    assert native_turn_id == (TURN_ID if committed else None)

    def links():
        return [json.loads(payload)["native_record_ref"] for (payload,) in db_read(lab, """
            SELECT payload FROM codex_evidence
            WHERE kind='native_record_bound' AND task_id=? AND operation_id=? AND turn_id=?
            ORDER BY event_id
        """, (task, operation, turn_id))]

    assert links() == (references[:2] if committed else [])
    reader = serve_codex(lab)
    assert ref(delivered_answer(reader, receipt, "--")) == {
        "task_id": task, "operation_id": operation, "turn_id": turn_id,
    }
    assert links() == references[:2]
    assert native_arrivals(lab, task, method) == originals
    assert reader.close() == 0
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert {row.get("method") for row in lab.peers.received("codex", connection=2)} == {
        "initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list",
    }
    assert db_read(lab, "SELECT kind FROM codex_action WHERE task_id=?", (task,)) == [("prompt",)]


@pytest.fixture
def callback_contract(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "contract"))
    from tests.contract.test_v024_codex_callbacks import assert_callback_arrivals, assert_callback_evidence, codex_record
    return assert_callback_evidence, codex_record, assert_callback_arrivals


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


def assert_historical_callback_evidence(lab, mcp, head, entry, inbound, item, codex_record):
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
    scope = json.loads(text)
    assert scope["request"] == request and scope["params"] == params
    assert scope["native_record_ref"] == entry["native_record_ref"]
    assert scope["review_sha256"] == entry["review_sha256"] == scope["scope_sha256"]
    assert len(scope["scope_sha256"]) == 64
    assert scope["options"] == entry["options"]
    assert item["id"] == params["itemId"]
    assert entry["file_changes"] == scope["file_changes"] == item["changes"]

    source_ref = scope["scope_native_record_ref"]
    source = codex_record(lab, head["task_id"], source_ref)
    assert ref(source) == ref(head)
    assert_historical_file_scope(source, request, item)
    reply = source["frame"]
    outbound = [json.loads(payload) for (payload,) in db_read(lab, """
        SELECT payload FROM codex_evidence
        WHERE task_id=? AND connection_id=? AND owner_epoch=? AND event_id<? AND kind='native_record'
          AND json_extract(payload,'$.direction')='out' AND json_extract(payload,'$.method')='thread/items/list'
    """, (head["task_id"], source["connection_id"], source["owner_epoch"], source_ref["event_id"]))]
    [query] = [raw["frame"] for raw in outbound if type(raw["frame"]["id"]) is type(reply["id"])
               and raw["frame"]["id"] == reply["id"]]
    wire = lab.peers.events("codex", connection=1)
    expected = {"threadId": params["threadId"], "turnId": params["turnId"]}
    matching_queries = [
        (index, entry["message"]) for index, entry in enumerate(wire)
        if entry["event"] == "recv" and entry["message"].get("method") == "thread/items/list"
        and {key: entry["message"]["params"].get(key) for key in expected} == expected
    ]
    assert query in [sent for _, sent in matching_queries]
    for offset, (index, sent) in enumerate(matching_queries):
        assert sent["params"] == expected
        end = matching_queries[offset + 1][0] if offset + 1 < len(matching_queries) else len(wire)
        [wire_reply] = [entry["message"] for entry in wire[index + 1:end]
                        if entry["event"] == "send" and "method" not in entry["message"]
                        and type(entry["message"].get("id")) is type(sent["id"]) and entry["message"]["id"] == sent["id"]]
        if sent == query:
            assert (wire_reply["id"], wire_reply["result"].get("nextCursor")) == (
                reply["id"], reply["result"].get("nextCursor"),
            )
            break
        cursor = wire_reply["result"]["nextCursor"]
        assert isinstance(cursor, str)
        expected = expected | {"cursor": cursor}
    assert_historical_file_scope(source | {"frame": wire_reply}, request, item)
    assert not [entry for entry in wire if entry["event"] == "send" and entry["message"].get("method") == "item/started"]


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
def test_codex_deferred_approval_review_references_verified_native_scope(lab, sample, callback_contract):
    helper, codex_record, assert_arrivals = callback_contract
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
    env = None
    if sample == "historical-file":
        staged, proceed = lab.directory / "approval-staged", lab.directory / "continue-approval"
        env = child_probe(lab, """
            from os import environ
            from pathlib import Path
            from time import monotonic, sleep
            from chancery.tasks.codex_controller import CodexController

            record = CodexController.record

            def hold_first_file_arrival(self, evidence):
                reference = record(self, evidence)
                if "pending_record_ref" in evidence:
                    assert record(self, evidence) == reference
                staged = Path(environ["CHANCERY_TEST_APPROVAL_STAGED"])
                if (evidence["method"] == "item/fileChange/requestApproval" and evidence["direction"] == "in"
                        and evidence["frame"]["params"].get("payloadOmitted") is True and not staged.exists()):
                    staged.touch()
                    release = Path(environ["CHANCERY_TEST_APPROVAL_RELEASE"])
                    deadline = monotonic() + 8
                    while not release.exists():
                        assert monotonic() < deadline
                        sleep(.01)
                return reference

            CodexController.record = hold_first_file_arrival
        """) | {"CHANCERY_TEST_APPROVAL_STAGED": str(staged), "CHANCERY_TEST_APPROVAL_RELEASE": str(proceed)}
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    task = receipt["task_id"]
    if sample == "historical-file":
        try:
            eventually(staged.exists, bool)
            [(staged_id, _)] = native_arrivals(lab, task, native["method"])
            observed = details(mcp, task, "observation")
            assert observed["latest_indexed_event"]["native_record_ref"]["event_id"] != staged_id
        finally:
            proceed.touch()
    lab.peers.wait_gate("codex", before_proof["gate"])
    waiting = eventually(lambda: native_arrivals(lab, task, native["method"]), lambda rows: len(rows) == 2)
    for _, payload in waiting:
        arrival = json.loads(payload)
        assert arrival["frame"]["params"]["payloadOmitted"] is True
        assert all(key not in arrival["frame"]["params"]
                   for key in ("command", "availableDecisions", "requestedSchema", "reason", "grantRoot"))
    head_before = mcp.call("status", task_id=task)
    assert not head_before.get("pending_requests")
    if sample == "historical-file":
        observed_before = details(mcp, task, "observation")
        if (latest := observed_before.get("latest_indexed_event")) is not None:
            assert latest["native_record_ref"]["event_id"] not in {event_id for event_id, _ in waiting}
    lab.peers.release("codex", before_proof["gate"])
    lab.peers.wait_gate("codex", "after-approval")
    head = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    [pending] = head["pending_requests"]
    if sample == "historical-file":
        assert_historical_callback_evidence(lab, mcp, head, pending, native, item, codex_record)
    else:
        helper(lab, mcp, head, pending, [file_step, request] if is_file else [request])
    assert_arrivals(lab, head, pending, native, deferred=True, count=2)
    assert native_arrivals(lab, task, native["method"]) == waiting
    [first, second] = [json.loads(raw) for _, raw in waiting]
    assert second["receive_seq"] == first["receive_seq"] + 1
    lab.peers.release("codex", "after-approval")
    assert ref(delivered_answer(mcp, receipt)) == ref(head)
    assert mcp.close() == 0
    assert_single_prompt_and_no_control(lab, head)
    assert db_read(lab, "SELECT state FROM codex_interaction WHERE task_id=?", (task,)) == [("ended",)]


def test_codex_committed_approval_receipt_survives_scope_verification(lab, callback_contract):
    _, codex_record, assert_arrivals = callback_contract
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
        from chancery.tasks.codex_controller import CodexController

        record = CodexController.record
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
                current = self._recorded_callback
                try:
                    late_retry = record(self, deepcopy(initial))
                    verified_retry = record(self, deepcopy(evidence))
                finally:
                    self._recorded_callback = current
                (directory / "verified-receipt").write_text(json.dumps([ref, late_retry, verified_retry]))
            return ref

        CodexController.record = retry_record
    """) | {"CHANCERY_TEST_RECEIPT_DIRECTORY": str(lab.directory)}
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    task = receipt["task_id"]
    first_path = lab.directory / "first-receipt"
    try:
        eventually(first_path.exists, bool)
        first, early_retry = json.loads(first_path.read_text())
        assert first == early_retry
        first_raw = codex_record(lab, task, first)
        assert first_raw["direction"] == "in" and first_raw["frame"]["params"]["payloadOmitted"] is True
        assert first_raw["pending_frame_sha256"] == fingerprint(native)
    finally:
        (lab.directory / "release-receipt").touch()

    lab.peers.wait_gate("codex", "review-ready")
    head = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
    verified, late_retry, verified_retry = json.loads((lab.directory / "verified-receipt").read_text())
    assert codex_record(lab, task, first) == first_raw
    assert first == late_retry
    assert verified == verified_retry == head["pending_requests"][0]["native_record_ref"]
    assert verified != first
    proof = codex_record(lab, task, verified)
    assert proof["direction"] == "in" and proof["frame"] == native
    assert proof["capture_native_record_ref"] == first and "receive_seq" not in proof
    assert_arrivals(lab, head, head["pending_requests"][0], native, deferred=True)
    lab.peers.release("codex", "review-ready")
    assert ref(delivered_answer(mcp, receipt)) == ref(head)
    assert_single_prompt_and_no_control(lab, head)
    assert mcp.close() == 0


@pytest.mark.parametrize("fault", (
    "rpc-type", "thread", "native-turn", "copy-sequence", "copy-missing-capture", "copy-null-capture",
    "copy-capture-type", "copy-wrong-turn", "copy-key", "capture-key", "capture-wrong-turn",
))
def test_codex_refuses_to_publish_an_approval_without_its_exact_arrival(lab, fault):
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=37)
    start = turn_steps()
    lab.peers.plan("codex", [*opening(lab), start[0], request, *start[1:], {"gate": "hold-until-check"}])
    path = lab.directory / "approval-publication"
    env = child_probe(lab, """
        from copy import deepcopy
        import json, os
        from hashlib import sha256
        from pathlib import Path
        from chancery.common import ToolError, dumps
        from chancery.tasks.codex_controller import CodexController

        record, emit = CodexController.record, CodexController.emit
        fault = os.environ["CHANCERY_TEST_CAPTURE_FAULT"]
        outcome = Path(os.environ["CHANCERY_TEST_CAPTURE_OUTCOME"])
        publication_fault = fault.startswith(("copy-", "capture-"))

        def replace_payload(db, ref, raw):
            encoded = dumps(raw, sort_keys=True).encode("utf-8")
            digest = sha256(encoded).hexdigest()
            db.execute("UPDATE codex_evidence_record SET payload=?,bytes=?,digest=? WHERE event_id=?",
                       (encoded, len(encoded), bytes.fromhex(digest), ref["event_id"]))
            return ref | {"byte_length": len(encoded), "sha256": digest}

        def change_source(self, evidence):
            if "pending_frame_sha256" in evidence and not publication_fault:
                evidence = deepcopy(evidence)
                frame = evidence["frame"]
                if fault == "rpc-type":
                    frame["id"] = str(frame["id"])
                else:
                    key = "threadId" if fault == "thread" else "turnId"
                    frame["params"][key] += "-wrong"
            try:
                ref = record(self, evidence)
            except ToolError as error:
                if "pending_record_ref" in evidence:
                    outcome.write_text(error.code)
                raise
            if "pending_record_ref" in evidence and publication_fault:
                # Present a self-consistent but invalid stored copy at publication.
                with self.state.write() as db:
                    [(payload,)] = db.execute("SELECT payload FROM codex_evidence WHERE event_id=?", (ref["event_id"],))
                    altered = json.loads(payload)
                    if fault == "copy-sequence":
                        altered["receive_seq"] = evidence["receive_seq"]
                    elif fault == "copy-missing-capture":
                        del altered["capture_native_record_ref"]
                    elif fault == "copy-null-capture":
                        altered["capture_native_record_ref"] = None
                    elif fault == "copy-capture-type":
                        altered["capture_native_record_ref"] = [altered["capture_native_record_ref"]]
                    elif fault == "copy-wrong-turn":
                        altered["native_turn_id"] += "-wrong"
                    elif fault == "capture-wrong-turn":
                        first_ref = altered["capture_native_record_ref"]
                        [(first_payload,)] = db.execute("SELECT payload FROM codex_evidence WHERE event_id=?",
                                                       (first_ref["event_id"],))
                        first = json.loads(first_payload) | {"native_turn_id": evidence["native_turn_id"] + "-wrong"}
                        altered["capture_native_record_ref"] = replace_payload(db, first_ref, first)
                    else:
                        wrong_key_id = (ref if fault == "copy-key" else evidence["pending_record_ref"])["event_id"]
                        db.execute("UPDATE codex_evidence_record SET event_key=? WHERE event_id=?", (bytes(32), wrong_key_id))
                    return replace_payload(db, ref, altered)
            return ref

        def observe_publication(self, event):
            result = emit(self, event)
            if event.get("kind") == "callback":
                outcome.write_text("rejected" if result is None else "published")
            return result

        CodexController.record = change_source
        CodexController.emit = observe_publication
    """) | {"CHANCERY_TEST_CAPTURE_FAULT": fault, "CHANCERY_TEST_CAPTURE_OUTCOME": str(path)}
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    expected = "rejected" if fault.startswith(("copy-", "capture-")) else "audit_unavailable"
    assert eventually(lambda: path.read_text() if path.exists() else "", bool) == expected
    task = receipt["task_id"]
    assert not mcp.call("status", task_id=task).get("pending_requests")
    assert db_read(lab, "SELECT count(*) FROM codex_interaction WHERE task_id=?", (task,)) == [(0,)]
    arrivals = native_arrivals(lab, task, request["send"]["method"])
    assert len(arrivals) == (2 if fault == "copy-missing-capture" else 1)
    _, payload = arrivals[0]
    assert json.loads(payload)["frame"]["params"]["payloadOmitted"] is True
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert all("method" in row and row["method"] != "turn/interrupt" for row in lab.peers.received("codex"))
    assert mcp.close() == 0


@pytest.mark.parametrize("late_copy", (False, True), ids=("cursor-page-two", "reject-late-copy"))
def test_codex_file_scope_requires_the_consumed_history_page(lab, callback_contract, late_copy):
    _, codex_record, assert_arrivals = callback_contract
    request = callback_step("file-request", workspace=lab.workspace, rpc_id=37)
    item = callback_step("file-item-started", workspace=lab.workspace)["send"]["params"]["item"]
    page = {"result": {"data": [{"turnId": TURN_ID, "item": item}], "nextCursor": None}}
    marker = 1800000000123
    cursor = "more-file-history"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), request,
        {"recv": item_query(), "capture_id": "first"},
        {"reply_to": "first", "send": {"result": {"data": [], "nextCursor": cursor}}},
        {"recv": item_query() | {"params": item_query()["params"] | {"cursor": cursor}}, "capture_id": "second"},
        *([{"reply_to": "first", "send": page | {"emittedAtMs": marker}}] if late_copy else []),
        {"reply_to": "second", "send": page},
        {"gate": "file-proof"}, resolved_step(37), *finish_turn(lab),
    ])
    outcome = lab.directory / "late-copy-outcome"
    env = None
    if late_copy:
        env = child_probe(lab, """
            from copy import deepcopy
            import json
            from os import environ
            from pathlib import Path
            from chancery.common import ToolError
            from chancery.state.codex_extension import evidence_ref
            from chancery.state.codex_payload import decode_payload
            from chancery.tasks.codex_controller import CodexController

            record = CodexController.record

            def substitute_response(self, evidence):
                if evidence["method"] != "item/fileChange/requestApproval" or "scope_sha256" not in evidence:
                    return record(self, evidence)
                with self.state.read() as db:
                    rows = db.execute('''
                        SELECT * FROM codex_evidence WHERE task_id=? AND connection_id=?
                          AND kind='native_record' AND body_id IS NOT NULL
                    ''', (self.task_id, self.connection))
                    [duplicate] = [row for row in rows if json.loads(decode_payload(db, row))["frame"].get("emittedAtMs")
                                   == int(environ["CHANCERY_TEST_LATE_COPY_MS"])]
                altered = deepcopy(evidence)
                altered["scope_native_record_ref"] = evidence_ref(duplicate)
                output = Path(environ["CHANCERY_TEST_LATE_COPY_OUTCOME"])
                try:
                    ref = record(self, altered)
                except ToolError as error:
                    output.write_text(error.code)
                    raise
                output.write_text("accepted")
                return ref

            CodexController.record = substitute_response
        """) | {"CHANCERY_TEST_LATE_COPY_OUTCOME": str(outcome), "CHANCERY_TEST_LATE_COPY_MS": str(marker)}
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "file-proof")
    if late_copy:
        assert eventually(lambda: outcome.read_text() if outcome.exists() else "", bool) == "audit_unavailable"
        assert not mcp.call("status", task_id=receipt["task_id"]).get("pending_requests")
        [(first_id, _), (duplicate_id, duplicate_bytes), (second_id, second_bytes)] = native_arrivals(
            lab, receipt["task_id"], "thread/items/list",
        )
        assert first_id < duplicate_id < second_id
        duplicate, second = json.loads(duplicate_bytes), json.loads(second_bytes)
        first_rpc, second_rpc = lab.peers.received("codex", method="thread/items/list")
        assert duplicate["frame"]["id"] == first_rpc["id"] and duplicate["frame"]["emittedAtMs"] == marker
        assert second["frame"]["id"] == second_rpc["id"]
        assert duplicate["frame"]["result"] == second["frame"]["result"]
        assert second["frame"]["result"]["data"][0]["item"]["changes"] == item["changes"]
        page_ref = evidence_ref(second_id, second_bytes)
        assert db_read(lab, "SELECT count(*) FROM codex_interaction WHERE task_id=?", (receipt["task_id"],)) == [(0,)]
    else:
        head = head_when(mcp, receipt, lambda row: row.get("pending_requests"))
        [pending] = head["pending_requests"]
        assert_historical_callback_evidence(lab, mcp, head, pending, request["send"], item, codex_record)
        assert_arrivals(lab, head, pending, request["send"], deferred=True)
        page_ref = pending["scope_native_record_ref"]
    [(evidence,)] = db_read(lab, """
        SELECT payload FROM codex_evidence WHERE task_id=?
          AND json_type(payload,'$.frame.consumed_file_page_ref')='object'
    """, (receipt["task_id"],))
    assert json.loads(evidence)["frame"]["consumed_file_page_ref"] == page_ref
    if not late_copy:
        lab.peers.release("codex", "file-proof")
        delivered_answer(mcp, receipt)
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert all("method" in row and row["method"] != "turn/interrupt" for row in lab.peers.received("codex"))
    assert mcp.close() == 0


def test_codex_rejects_command_changed_before_the_approval_record_is_committed(lab):
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=37)
    start = turn_steps()
    outcome = lab.directory / "changed-approval-outcome"
    env = child_probe(lab, """
        from copy import deepcopy
        from os import environ
        from pathlib import Path
        from chancery.common import ToolError
        from chancery.native.codex.callbacks import decode_callback
        from chancery.tasks.codex_controller import CodexController

        record = CodexController.record

        def change_scope(self, evidence):
            if "scope_sha256" not in evidence or (
                evidence["direction"] != "local" and "pending_record_ref" not in evidence
            ):
                return record(self, evidence)
            changed = deepcopy(evidence)
            params = changed["frame"]["params"]
            params["command"] = "offline altered approval scope"
            changed["scope_sha256"] = decode_callback(changed["method"], params, None).scope_sha256
            outcome = Path(environ["CHANCERY_TEST_APPROVAL_OUTCOME"])
            try:
                reference = record(self, changed)
            except ToolError as error:
                outcome.write_text(error.code)
                raise
            outcome.write_text("accepted")
            return reference

        CodexController.record = change_scope
    """) | {"CHANCERY_TEST_APPROVAL_OUTCOME": str(outcome)}
    lab.peers.plan("codex", [
        *opening(lab), start[0], request, *start[1:], {"gate": "hold-after-proof"},
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    assert eventually(lambda: outcome.read_text() if outcome.exists() else "", bool) == "audit_unavailable"
    task = receipt["task_id"]
    assert db_read(lab, """
        SELECT event_id FROM codex_evidence
        WHERE task_id=? AND instr(CAST(payload AS TEXT),'offline altered approval scope')>0
    """, (task,)) == []
    [(_, payload)] = native_arrivals(lab, task, request["send"]["method"])
    assert json.loads(payload)["frame"]["params"]["payloadOmitted"] is True
    assert not mcp.call("status", task_id=task).get("pending_requests")
    assert db_read(lab, "SELECT kind FROM codex_action WHERE task_id=?", (task,)) == [("prompt",)]
    assert all("method" in row and row["method"] != "turn/interrupt" for row in lab.peers.received("codex"))
    assert len(lab.peers.received("codex", method="turn/start")) == 1


@pytest.mark.parametrize("sample", ("command-request", "file-request"))
def test_codex_early_replay_of_written_reply_is_persisted_as_unrespondable(lab, sample):
    request = callback_step(sample, workspace=lab.workspace, rpc_id=37)
    start = turn_steps()
    changes, history = None, []
    if sample == "file-request":
        item = callback_step("file-item-started", workspace=lab.workspace)["send"]["params"]["item"]
        changes = item["changes"]
        history = history_steps(lab.workspace, items={TURN_ID: [[item]]})
    env = child_probe(lab, """
        from json import loads
        from os import environ
        from chancery.common import dumps
        from chancery.native.codex.callbacks import decode_callback
        from chancery.tasks.codex import CodexDriver
        from chancery.tasks.records import add_action

        bind_turn = CodexDriver._bind_turn

        def with_previous_reply(self, binding, client_id, native_id, method, ref, *, from_start):
            frame = loads(environ["CHANCERY_TEST_PRIOR_CALLBACK"])
            callback = decode_callback(frame["method"], frame["params"], loads(environ["CHANCERY_TEST_PRIOR_CHANGES"]))
            previous = "offline-previous-connection"
            sibling = self._request_identity(frame["id"], frame["method"], frame["params"], None)
            sibling.update(connection_id=previous, owner_epoch=self.owner_epoch - 1, native_turn_id=native_id)
            controller = self._record.__self__
            with controller.state.write() as db:
                task = controller._owned(db)
                db.execute("INSERT INTO codex_connection VALUES (?,?,?,'offline')",
                           (previous, binding.task_id, sibling["owner_epoch"]))
                db.execute("INSERT INTO codex_interaction VALUES (?,?,?,?,?,?,?,1,?,'reply_written')",
                           ("old-request", binding.task_id, binding.operation_id, binding.turn_id, previous,
                            dumps(frame["id"]), frame["method"],
                            dumps({"request": sibling, "scope_sha256": callback.scope_sha256})))
                action = add_action(db, task, binding.operation_id, binding.turn_id, "reply",
                                    f"reply:{binding.operation_id}:old-request",
                                    {"connection_id": previous}, request_id="old-request")
                db.execute("UPDATE codex_action SET phase='sent' WHERE action_id=?", (action["action_id"],))
            return bind_turn(self, binding, client_id, native_id, method, ref, from_start=from_start)

        CodexDriver._bind_turn = with_previous_reply
    """) | {"CHANCERY_TEST_PRIOR_CALLBACK": json.dumps(request["send"]), "CHANCERY_TEST_PRIOR_CHANGES": json.dumps(changes)}
    lab.peers.plan("codex", [
        *opening(lab), start[0], request, *start[1:], *history, {"gate": "after-replay"}, *finish_turn(lab),
    ])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "after-replay")
    task = receipt["task_id"]
    [(payload,)] = eventually(lambda: db_read(lab, "SELECT payload FROM codex_evidence WHERE task_id=? AND kind='callback'",
                                              (task,)), bool)
    callback = json.loads(payload)
    assert callback["respondable"] is False
    assert db_read(lab, "SELECT request_id,state FROM codex_interaction WHERE task_id=?", (task,)) == [
        ("old-request", "reply_written"),
    ]
    assert [row["message"] for row in lab.peers.events("codex") if row["event"] == "send"
            and row["message"].get("method") == request["send"]["method"]] == [request["send"]]
    [arrival] = native_arrivals(lab, task, callback["method"])
    [view] = db_read(lab, """
        SELECT event_id,payload FROM codex_evidence WHERE task_id=? AND kind='native_record'
          AND json_extract(payload,'$.capture_native_record_ref.event_id')=?
    """, (task, arrival[0]))
    assert callback["native_record_ref"] == evidence_ref(*view)
    proof = evidence_payload(lab, task, callback["native_record_ref"])
    assert proof["direction"] == "in" and proof["frame"] == request["send"]
    assert proof["capture_native_record_ref"] == evidence_ref(*arrival) and "receive_seq" not in proof
    lab.peers.release("codex", "after-replay")
    head = delivered_answer(mcp, receipt)
    assert not head.get("pending_requests") and mcp.close() == 0
    assert_single_prompt_and_no_control(lab, head, prior_reply=True)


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
        from chancery.tasks.codex_controller import CodexController

        route = CodexDriver._route
        record = CodexController.record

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
        CodexController.record = witness_record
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
    turn = selected_turn(mcp, head)
    if source == "opening-reply":
        original = evidence_payload(lab, head["task_id"], turn["native_binding"]["native_record_ref"])
        assert original["method"] == "turn/start" and original["direction"] == "in"
        assert [(entry["id"], entry["type"]) for entry in original["frame"]["result"]["turn"]["items"]] == [
            (entry["id"], entry["type"]) for entry in (item, commentary)
        ]
    lab.peers.release("codex", "answer-delivered")
    eventually(routed.exists, bool)
    received = [row["message"] for row in lab.peers.events("codex")
                if row["event"] == "send" and row["message"] in (delta, patch, unknown)]
    assert received == [delta, delta, patch, patch, unknown]
    task = head["task_id"]
    late = sorted(row for method in (delta_method, file_method) for row in native_arrivals(lab, task, method)
                  if row[0] > turn["answer_ref"]["event_id"])
    assert len(late) == 5
    refs = [evidence_ref(*row) for row in late]
    assert refs == [json.loads(line) for line in returned.read_text().splitlines()]
    raw = [evidence_payload(lab, task, reference) for reference in refs]
    assert [row["frame"] for row in raw] == received
    assert [row["receive_seq"] for row in raw] == list(range(raw[0]["receive_seq"], raw[0]["receive_seq"] + 5))
    assert all(row["operation_id"] is row["turn_id"] is row["native_turn_id"] is None for row in raw)
    links = current_item_links(lab, task, turn["turn_id"])
    assert [link["native_record_ref"] for link in links] == refs[:4]
    assert all(ref(link) == ref(head) and link["native_turn_id"] == TURN_ID for link in links)
    assert selected_turn(mcp, delivered_answer(mcp, receipt))["answer_ref"] == turn["answer_ref"]
    retired(lab, mcp, task)
    assert mcp.close() == 0
    assert_single_prompt_and_no_control(lab, head)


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
    sentinel = "unknown-after-reopen"
    if second_reply:
        turn = start[1]["send"]["result"]["turn"] | {"items": [file | {"id": sentinel}]}
        start.append({"reply_to": "turn", "send": {"result": {"turn": turn}}})
    terminal_a, terminal_b = terminal_turn(), terminal_turn(SECOND_TURN)
    first_text, second_text = "first recovered body", "second recovered body"
    lab.peers.plan("codex", [
        *opening(lab), *start, terminal_frame(terminal_a), {"recv": item_query(), "capture_id": "writer-answer-a"},
        *([{"reply_to": "writer-answer-a", "send": final_page(first_text)}] if delivered_before_exit else []),
        {"gate": "writer-first-answer"},
    ])
    if two_turns:
        plan_codex_resume(lab, [
            *history_steps(lab.workspace, turns=[[terminal_a]], items={TURN_ID: [[]], SECOND_TURN: [[]]}),
            *turn_steps(turn_id=SECOND_TURN, label="second"), terminal_frame(terminal_b),
            {"gate": "writer-both-answers-held"},
        ])
    writer = serve_codex(lab)
    receipt = accepted(writer.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "writer-first-answer")
    first = head_when(writer, receipt, lambda row: row["prompt_terminal"] and row["final"] is delivered_before_exit)
    first_saved = selected_turn(writer, first)
    opening_ref = first_saved["native_binding"]["native_record_ref"]
    archived = evidence_payload(lab, first["task_id"], opening_ref)
    assert archived["method"] == "turn/start" and archived["direction"] == "in"
    assert [(item["id"], item["type"]) for item in archived["frame"]["result"]["turn"]["items"]] == [
        (item["id"], item["type"]) for item in (file, agent)
    ]
    if second_reply:
        [original, duplicate] = [(event_id, json.loads(raw)) for event_id, raw in native_arrivals(
            lab, first["task_id"], "turn/start",
        )]
        assert original[0] == opening_ref["event_id"] and duplicate[0] > original[0]
        matched, later = original[1]["frame"], duplicate[1]["frame"]
        assert (type(later["id"]), later["id"]) == (type(matched["id"]), matched["id"])
        assert later["result"]["turn"]["id"] == matched["result"]["turn"]["id"] == TURN_ID
        assert [item["id"] for item in later["result"]["turn"]["items"]] == [sentinel]
    if delivered_before_exit:
        assert answer_text(writer, first) == first_text
        answer_ref = first_saved["answer_ref"]
    if two_turns:
        lab.peers.release("codex", "writer-first-answer")
        wait_for_codex_retirement(lab, first["task_id"])
        second = accepted(writer.call("followup", task_id=first["task_id"], request_key="observer-followup",
                                      instruction="second offline turn"), "codex")
        lab.peers.wait_gate("codex", "writer-both-answers-held", connection=2)
        second = head_when(writer, second, lambda row: row["prompt_terminal"])
        second_binding = selected_turn(writer, second)["native_binding"]
        assert not second["final"]
    assert writer.kill() < 0
    wait_for_due_answer_probes(lab, first["task_id"])

    file_method, delta_method = "item/fileChange/patchUpdated", "item/agentMessage/delta"
    common = {"threadId": THREAD_ID, "turnId": TURN_ID}
    patch = {"method": file_method, "params": common | {"itemId": file["id"], "changes": file["changes"]}}
    delta = {"method": delta_method, "params": common | {"itemId": agent["id"], "delta": "recovered late"}}
    unknown = patch | {"params": patch["params"] | {"itemId": sentinel}}
    known = [patch, patch, delta, delta] if two_turns else [patch, patch]
    wire_input = [*known, unknown]
    updates = [{"send": message} for message in wire_input]
    held_turn = SECOND_TURN if two_turns else TURN_ID
    observer_connection = 3 if two_turns else 2
    finished = [terminal_a, terminal_b] if two_turns else [terminal_a]
    completed_items = {TURN_ID: [[final_item(first_text)]]} if two_turns and not delivered_before_exit else {}
    history = history_steps(lab.workspace, turns=[finished], items=completed_items)
    if before_history:
        catalog = next(step["respond_to"] for step in history if "respond_to" in step
                       and step["respond_to"]["recv"]["method"] == "thread/turns/list"
                       and step["respond_to"].get("params_absent"))
        history = [
            history[0], {"recv": catalog["recv"], "capture_id": "observer-catalog"}, *updates,
            {"reply_to": "observer-catalog", "send": catalog["send"]}, *history[1:],
        ]
    lab.peers.plan("codex", [
        *initialize_steps(), *history,
        {"recv": item_query(held_turn), "capture_id": "held-answer"}, {"gate": "observer-answer-held"},
        *([] if before_history else updates), {"gate": "observer-updates-sent"},
        {"reply_to": "held-answer", "send": final_page(second_text if two_turns else first_text, held_turn)},
    ], connection=observer_connection)
    routed = lab.directory / "observer-updates-routed"
    env = child_probe(lab, """
        from os import environ
        from pathlib import Path
        from chancery.tasks.codex import CodexDriver

        route = CodexDriver._route

        def witness(self, packet):
            route(self, packet)
            if packet.message.get("params", {}).get("itemId") == "unknown-after-reopen":
                Path(environ["CHANCERY_TEST_OBSERVER_ROUTED"]).touch()

        CodexDriver._route = witness
    """) | {"CHANCERY_TEST_OBSERVER_ROUTED": str(routed)}
    observer = serve_codex(lab, env=env)
    lab.peers.wait_gate("codex", "observer-answer-held", connection=observer_connection)
    originals = [ref(first), ref(second)] if two_turns else [ref(first)]

    def read_turns():
        return observer.call("wait", tasks=originals, seconds=0)["completed"]

    if two_turns:
        completed = eventually(read_turns, lambda rows: len(rows) == 2 and rows[0]["final"])
        assert not completed[1]["final"] and answer_text(observer, completed[0]) == first_text
        delivered_ref = selected_turn(observer, completed[0])["answer_ref"]
        if delivered_before_exit:
            assert delivered_ref == answer_ref
    else:
        completed = eventually(read_turns, lambda rows: len(rows) == 1)
        assert not completed[0]["final"]
    assert [ref(row) for row in completed] == originals
    lab.peers.release("codex", "observer-answer-held", connection=observer_connection)
    lab.peers.wait_gate("codex", "observer-updates-sent", connection=observer_connection)
    eventually(routed.exists, bool)
    transcript = [row["message"] for row in lab.peers.events("codex", connection=observer_connection)
                  if row["event"] == "send"]
    assert [message for message in transcript if message.get("method") in (file_method, delta_method)] == wire_input
    first_catalog = lab.peers.received("codex", connection=observer_connection, method="thread/turns/list")[0]
    [catalog_reply] = [index for index, message in enumerate(transcript) if message.get("id") == first_catalog["id"]]
    assert (transcript.index(unknown) < catalog_reply) is before_history
    evidence = db_read(lab, """
        SELECT event_id,payload,bytes,sha256 FROM codex_evidence
        WHERE task_id=? AND kind='native_record' AND event_id>?
          AND json_extract(payload,'$.method') IN (?,?) ORDER BY event_id
    """, (first["task_id"], opening_ref["event_id"], file_method, delta_method))
    saved = [json.loads(payload) for _, payload, _, _ in evidence]
    assert [row["frame"] for row in saved] == wire_input
    assert all(len(payload) == size and sha256(payload).hexdigest() == digest for _, payload, size, digest in evidence)
    assert all(row["direction"] == "in" and "capture_native_record_ref" not in row
               and row["connection_id"] != archived["connection_id"] and row["owner_epoch"] > archived["owner_epoch"]
               for row in saved)
    assert [row["receive_seq"] for row in saved] == list(range(saved[0]["receive_seq"], saved[0]["receive_seq"] + len(saved)))
    links = {}
    for (payload,) in db_read(lab, """
        SELECT payload FROM codex_evidence WHERE task_id=? AND connection_id=? AND kind='native_record_bound'
    """, (first["task_id"], saved[0]["connection_id"])):
        link = json.loads(payload)
        target = link["native_record_ref"]["event_id"]
        assert target not in links
        links[target] = link
    memberships = []
    for (event_id, payload, _, _), raw in zip(evidence, saved, strict=True):
        if event_id in links:
            assert raw["operation_id"] is None and raw["turn_id"] is None
            assert links[event_id]["native_record_ref"] == evidence_ref(event_id, payload)
        bound = links.get(event_id, raw)
        memberships.append((bound["operation_id"], bound["turn_id"], bound["native_turn_id"]))
    assert memberships == [(first["operation_id"], first["turn_id"], TURN_ID)] * len(known) + [(None, None, None)]
    lab.peers.release("codex", "observer-updates-sent", connection=observer_connection)
    final = eventually(read_turns, lambda rows: len(rows) == len(originals) and all(row["final"] for row in rows))
    assert [ref(row) for row in final] == originals
    assert [answer_text(observer, row) for row in final] == ([first_text, second_text] if two_turns else [first_text])
    restored = selected_turn(observer, final[0])
    assert restored["native_binding"]["native_record_ref"] == opening_ref
    assert evidence_payload(lab, first["task_id"], opening_ref) == archived
    if two_turns:
        assert restored["answer_ref"] == delivered_ref
        assert selected_turn(observer, final[1])["native_binding"] == second_binding
    assert [len(lab.peers.received("codex", connection=n, method="turn/start"))
            for n in range(1, observer_connection)] == [1] * len(originals)
    assert {row["method"] for row in lab.peers.received("codex", connection=observer_connection)} == {
        "initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list",
    }
    queried = lab.peers.received("codex", connection=observer_connection, method="thread/items/list")
    assert [row["params"]["turnId"] for row in queried] == (
        [SECOND_TURN] if delivered_before_exit else [TURN_ID, SECOND_TURN] if two_turns else [TURN_ID]
    )
    assert observer.close() == 0


def test_codex_observation_locally_degrades_for_invalid_evidence_json(lab):
    delta = agent_message_steps(text="--")[1]
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "after-round-readback"}, delta, delta, {"gate": "before-answer"},
        *history_steps(lab.workspace, items={TURN_ID: [[final_item("--")]]}), *completed_steps(text="--")[-3:],
    ])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    task = receipt["task_id"]
    eventually(lambda: db_read(lab, """
        SELECT 1 FROM codex_evidence WHERE task_id=? AND kind='native_record'
        AND json_extract(payload,'$.method')='thread/read' AND json_extract(payload,'$.direction')='in'
        AND json_extract(payload,'$.native_turn_id')=?
    """, (task, TURN_ID)), bool)
    lab.peers.release("codex", "after-round-readback")
    lab.peers.wait_gate("codex", "before-answer")
    arrivals = eventually(lambda: native_arrivals(lab, task, "item/agentMessage/delta"), lambda rows: len(rows) == 2)
    arrival_id, payload = arrivals[-1]
    expected = evidence_ref(arrival_id, payload)
    eventually(lambda: details(mcp, task, "observation"),
               lambda row: (row.get("latest_indexed_event") or {}).get("native_record_ref") == expected)
    with sqlite3.connect(lab.root / "store/state.sqlite3") as db:
        (packed,) = db.execute("""
            SELECT packed FROM codex_evidence_record WHERE event_id=? AND pack_kind=5 AND page_prefix=X''
        """, (arrival_id,)).fetchone()
        db.execute("UPDATE codex_evidence_record SET packed=? WHERE event_id=?", (b"[]", arrival_id))
        db.commit()
        try:
            observation = details(mcp, task, "observation")
            assert observation["latest_indexed_event"] is None
            assert observation["projection"] and details(mcp, task, "turns")["turns"]
        finally:
            db.execute("UPDATE codex_evidence_record SET packed=? WHERE event_id=?", (packed, arrival_id))
            db.commit()
    assert details(mcp, task, "observation")["latest_indexed_event"]["native_record_ref"] == expected
    lab.peers.release("codex", "before-answer")
    delivered_answer(mcp, receipt, "--")
    assert mcp.close() == 0


@pytest.mark.parametrize("cut", ("early-close", "file-terminal", "file-close", "early-eof", "repeat-rpc"))
def test_codex_retains_both_arrivals_before_binding_scope_or_rpc_consumption(lab, cut):
    start = turn_steps()
    close = resolved_step(37)
    gate = {"gate": "before-terminal"}
    if cut == "early-close":
        request = callback_step("command-request", workspace=lab.workspace, rpc_id=37)
        twin = close
        steps = [start[0], request, twin, twin, *start[1:]]
    elif cut == "repeat-rpc":
        twin = start[1]
        steps = [*start[:2], twin, *start[2:]]
    elif cut == "early-eof":
        twin = agent_message_steps(text="--")[1]
        steps = [start[0], twin, twin, {"gate": "cut-before-ack"}, {"exit": 17}]
    else:
        twin = callback_step("file-request", workspace=lab.workspace, rpc_id=37)
        twin["send"]["params"]["opaqueEvidence"] = "OFFLINE_UNPROVED_FILE_SCOPE"
        steps = [*start, twin, twin, {"recv": item_query(), "capture_id": "withheld-scope"}]
        if cut == "file-close":
            steps += [close, gate]
    method = twin["send"].get("method", "turn/start")
    refs_path = lab.directory / "receive-refs.jsonl"
    cleared = lab.directory / "scope-cleared"
    env = child_probe(lab, """
        import json
        from os import environ
        from pathlib import Path
        from chancery.tasks.codex import CodexDriver
        from chancery.tasks.codex_controller import CodexController

        record = CodexController.record
        advance = CodexDriver._advance_file_scopes

        def witness(self, evidence):
            ref = record(self, evidence)
            if evidence["direction"] == "in" and evidence["method"] == environ["CHANCERY_TEST_METHOD"]:
                with Path(environ["CHANCERY_TEST_REFS"]).open("a", encoding="utf-8") as output:
                    print(json.dumps(ref), file=output)
            return ref

        def observe(self):
            result = advance(self)
            if self._active and 37 in self._resolved and not self._file_reads:
                Path(environ["CHANCERY_TEST_SCOPE_CLEARED"]).touch()
            return result

        CodexController.record = witness
        CodexDriver._advance_file_scopes = observe
    """) | {"CHANCERY_TEST_METHOD": method, "CHANCERY_TEST_REFS": str(refs_path),
            "CHANCERY_TEST_SCOPE_CLEARED": str(cleared)}
    lab.peers.plan("codex", [*opening(lab), *steps, *([] if cut == "early-eof" else finish_turn(lab))])
    mcp = serve_codex(lab, env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    if cut == "file-close":
        lab.peers.wait_gate("codex", gate["gate"])
        eventually(cleared.exists, bool)
        active = head_when(mcp, receipt, lambda row: row["native_start_evidence"] and "pending_requests" in row)
        assert not active["prompt_terminal"] and active["pending_requests"] == []
        lab.peers.release("codex", gate["gate"])
    if cut == "early-eof":
        lab.peers.wait_gate("codex", "cut-before-ack")
        head_when(mcp, receipt, lambda row: row["write_status"] == "written")
        saved_before_eof = eventually(lambda: native_arrivals(lab, receipt["task_id"], method),
                                      lambda rows: len(rows) == 2)
        assert current_item_links(lab, receipt["task_id"], receipt["turn_id"]) == []
        [written] = lab.peers.received("codex", method="turn/start")
        original_items = [user_item(written["params"]["clientUserMessageId"]), final_item("--")]
        lab.peers.plan("codex", [
            *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]],
                                                items={TURN_ID: [original_items]}, other_process=True),
        ], connection=2)
        lab.peers.release("codex", "cut-before-ack")
        head = delivered_answer(mcp, receipt, "--")
    else:
        head = delivered_answer(mcp, receipt)
    turn = selected_turn(mcp, head)
    assert head["pending_requests"] == []
    assert mcp.close() == 0

    expected = twin["send"]
    if cut == "repeat-rpc":
        [written] = lab.peers.received("codex", method="turn/start")
        expected = {**expected, "id": written["id"]}
    sent = [row["message"] for row in lab.peers.events("codex")
            if row["event"] == "send" and row["message"] == expected]
    assert sent == [expected, expected]
    rows = db_read(lab, """
        SELECT event_id,payload,bytes,sha256 FROM codex_evidence WHERE kind='native_record' AND task_id=?
        AND json_extract(CAST(payload AS TEXT),'$.direction')='in'
        AND json_extract(CAST(payload AS TEXT),'$.method')=? ORDER BY event_id
    """, (head["task_id"], method))
    assert len(rows) == 2
    refs = [{"source": "codex_app_server", "event_id": index, "byte_length": size, "sha256": digest}
            for index, payload, size, digest in rows if len(payload) == size and sha256(payload).hexdigest() == digest]
    assert refs == [json.loads(line) for line in refs_path.read_text().splitlines()]
    assert len(refs) == 2 and refs[0]["event_id"] != refs[1]["event_id"]
    originals = [json.loads(row[1]) for row in rows]
    first, second = [original["receive_seq"] for original in originals]
    assert second == first + 1
    if cut.startswith("file-"):
        expected = {**expected, "params": {key: expected["params"][key] for key in ("threadId", "turnId", "itemId")}
                    | {"payloadOmitted": True}}
        assert all(ref(original) == ref(head) for original in originals)
        assert db_read(lab, """
            SELECT event_id FROM codex_evidence WHERE task_id=?
              AND instr(CAST(payload AS TEXT),'OFFLINE_UNPROVED_FILE_SCOPE')>0
        """, (head["task_id"],)) == []
    elif cut in ("early-close", "early-eof"):
        assert all(original["operation_id"] is original["turn_id"] is original["native_turn_id"] is None
                   for original in originals)
    assert [original["frame"] for original in originals] == [expected, expected]

    if cut == "repeat-rpc":
        assert turn["native_binding"]["native_record_ref"] == refs[0]
    if cut == "early-close":
        [(payload,)] = db_read(lab, "SELECT payload FROM codex_evidence WHERE task_id=? AND kind='callback_resolved'",
                               (head["task_id"],))
        assert json.loads(payload)["native_record_ref"] == refs[0]
        assert refs[1]["event_id"] < turn["native_binding"]["native_record_ref"]["event_id"]
    if cut == "file-terminal":
        assert refs[1]["event_id"] < turn["terminal_ref"]["event_id"]
    if cut in ("early-eof", "file-close"):
        method, direction, path, value = (
            (None, "local", "$.frame.reason", "native_connection_lost") if cut == "early-eof"
            else ("serverRequest/resolved", "in", "$.frame.params.requestId", 37)
        )
        [first_boundary] = db_read(lab, """
            SELECT min(event_id) FROM codex_evidence WHERE task_id=? AND connection_id=? AND kind='native_record'
            AND json_extract(CAST(payload AS TEXT),'$.method') IS ?
            AND json_extract(CAST(payload AS TEXT),'$.direction')=?
            AND json_extract(CAST(payload AS TEXT),?)=?
        """, (head["task_id"], originals[0]["connection_id"], method, direction, path, value))
        assert refs[1]["event_id"] < first_boundary[0]
    assert db_read(lab, "SELECT state FROM codex_interaction WHERE task_id=?", (head["task_id"],)) == (
        [("ended",)] if cut == "early-close" else []
    )
    assert db_read(lab, "SELECT kind FROM codex_action WHERE task_id=?", (head["task_id"],)) == [("prompt",)]
    assert db_read(lab, "SELECT kind FROM codex_evidence WHERE task_id=? AND kind IN ('turn_bound','terminal') ORDER BY event_id",
                   (head["task_id"],)) == [("turn_bound",), ("terminal",)]
    original_wire = lab.peers.received("codex")
    assert sum(message.get("method") == "turn/start" for message in original_wire) == 1
    assert {message.get("method") for message in original_wire} <= {
        "initialize", "initialized", "thread/start", "thread/read", "turn/start", "thread/items/list",
    }
    if cut == "early-eof":
        assert {message.get("method") for message in lab.peers.received("codex", connection=2)} <= {
            "initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list",
        }
        assert [evidence_ref(*row) for row in saved_before_eof] == refs
        links = current_item_links(lab, head["task_id"], turn["turn_id"])
        assert [link["native_record_ref"] for link in links] == refs
        assert all(link["native_turn_id"] == TURN_ID and link["reason"] == "verified_item_type" for link in links)


def test_codex_same_request_withdrawal_removes_pending_review(lab):
    item = callback_step("command-item-started", workspace=lab.workspace)
    request = callback_step("command-request", workspace=lab.workspace, rpc_id=0)
    malformed = callback_step("command-request", workspace=lab.workspace, rpc_id=0)
    malformed["send"]["params"]["availableDecisions"] = "offline malformed decisions"
    malformed["fault"] = "malformed-repeat-of-original-request"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), item, request, {"gate": "review-published"},
        malformed, {"gate": "withdrawal-published"}, *finish_turn(lab),
    ])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    before = head_when(mcp, receipt, lambda row: row["state"] == "waiting_for_approval")
    [pending] = before["pending_requests"]
    choice = next(option["option_id"] for option in pending["options"] if option["respondable"])
    lab.peers.release("codex", "review-published")
    after = head_when(mcp, receipt, lambda row: (row.get("diagnostic") or {}).get("code") == "native_callback_unbound"
                      and row.get("pending_requests") == [])
    assert ref(after) == ref(before)
    assert after["state"] == "running" and after["pending_requests"] == []

    published, withdrawn = (json.loads(payload) for (payload,) in db_read(lab, """
        SELECT payload FROM codex_evidence WHERE kind='callback' AND turn_id=? ORDER BY event_id
    """, (before["turn_id"],)))
    assert published["respondable"] is True and withdrawn["respondable"] is False
    assert published["request"] == withdrawn["request"]
    assert published["request"]["rpc_id"] == 0 and type(published["request"]["rpc_id"]) is int
    assert published["scope_sha256"] == withdrawn["scope_sha256"] == pending["review_sha256"]
    refused(mcp.call("respond", task_id=before["task_id"], request_id=pending["request_id"],
                     option_id=choice, review_sha256=pending["review_sha256"]), "permission_changed")
    lab.peers.release("codex", "withdrawal-published")
    delivered_answer(mcp, receipt)
    assert mcp.close() == 0
    assert all("method" in message for message in lab.peers.received("codex"))


@pytest.mark.parametrize("last_snapshot", [False, True], ids=["last-missing", "last-observed"])
def test_codex_cumulative_usage_needs_a_proved_turn_boundary(lab, last_snapshot):
    first_updates = ("usage-first", "usage-first-final", "usage-first-final") if last_snapshot else ("usage-first",)
    next_text = "second accounting answer"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *finish_turn(lab, usage=first_updates),
    ])
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN, label="accounting-next"),
        *finish_turn(lab, next_text, turn_id=SECOND_TURN, usage=("usage-second", "usage-second")),
    ])
    mcp = serve_codex(lab)
    first = delivered_answer(mcp, accepted(mcp.dispatch("codex"), "codex"))
    retired(lab, mcp, first["task_id"])
    receipt = accepted(mcp.call("followup", task_id=first["task_id"], request_key="accounting-next",
                                instruction="continue the accounting test"), "codex")
    second = delivered_answer(mcp, receipt, next_text, native_turn=SECOND_TURN)
    report = report_usage(lab, first["task_id"])
    originals = {row["turn_id"]: row for row in report["records"]}
    first_row, second_row = originals[first["turn_id"]], originals[second["turn_id"]]
    assert ref(first_row) == ref(first) and ref(second_row) == ref(second)
    assert first_row["total_tokens"] == (41_627 if last_snapshot else 20_731)
    assert len(first_row["source_refs"]) == (2 if last_snapshot else 1)
    for head, updates, native_turn in (
        (first, first_updates, TURN_ID), (second, ("usage-second", "usage-second"), SECOND_TURN),
    ):
        evidence = db_read(lab, """
            SELECT payload FROM codex_evidence WHERE turn_id=? AND kind='native_record'
              AND json_extract(CAST(payload AS TEXT),'$.method')='thread/tokenUsage/updated' ORDER BY event_id
        """, (head["turn_id"],))
        assert [json.loads(payload)["frame"] for (payload,) in evidence] == [
            frame(name, turn_id=native_turn) for name in updates
        ]
    if last_snapshot:
        assert second_row["state"] == "settled" and second_row["total_tokens"] == 27_109
        assert report["totals"]["total_tokens"] == 68_736
    else:
        assert second_row["state"] == "partial" and second_row["total_tokens"] is None
        assert report["totals"]["total_tokens"] is None
        assert "usage_cross_turn_delta_unattributed" in second_row["unknown_limits"]

    [source] = second_row["source_refs"]
    [(payload,)] = db_read(lab, "SELECT payload FROM codex_evidence WHERE event_id=?", (source["event_id"],))
    assert sha256(payload).hexdigest() == source["sha256"] and len(payload) == source["byte_length"]
    original = json.loads(payload)
    assert (original["thread_id"], original["native_turn_id"], ref(original)) == (THREAD_ID, SECOND_TURN, ref(second))
    observed = original["frame"]["params"]["tokenUsage"]
    assert (observed["total"]["totalTokens"], observed["last"]["totalTokens"]) == (68_736, 27_109)
    assert mcp.close() == 0
