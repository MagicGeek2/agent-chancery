"""Codex app-server work, cancellation, recovery, and final text through MCP stdio."""

from hashlib import sha256
import json
import os
from pathlib import Path
import signal
from textwrap import dedent

import pytest

from chancery.native.process import ProcessExit, process_exit_state, process_identity
from chancery.native import encode
from chancery.permissions.source import source_text
from chancery.tasks.codex import _inbound_evidence
from mcp_cases import accepted, codex_followup_check, db_read, details, eventually, pages, ref, refused, retired
import test_v024_codex_peer as peer_client
from peers.codex_frames import (
    FINAL_TEXT, THREAD_ID, TURN_ID, agent_message_steps, callback_step, frame, history_steps,
    initialize_steps, plan_codex_resume, respond_to, resume_steps, terminal_turn, turn_steps, user_item,
)
from v024_cases import assert_committed_admission, business_frames, call_record, connect, leave_original_process_unverified, wait_original
from v024_codex_cases import (
    CODEX_VERSION, SECOND_TURN, WRONG_THREAD, WRONG_TURN, active_turn,
    assert_turn_originals, begin_codex, clean_codex_ledgers, codex_answer, codex_head, codex_record,
    final_item, final_turn, native_calls, observe_codex_history, opening, prompt_action,
)
from test_peers import WireClient
from unit.codex_service_cases import signal_verified_peer, verify_peer_child
from v024_faults import NativeTrace


pytestmark = pytest.mark.v024("a")


@pytest.mark.parametrize(("home_source", "explicit"), [
    ("environment", False), ("argument", True), ("default", False),
], ids=["native-defaults", "explicit-model-and-effort", "default-user-home"])
def test_handshake_admission_write_start_and_final_are_independent(lab, home_source, explicit):
    options = {"model": "offline-model-override", "reasoning_effort": "low"} if explicit else {}
    alternate_workspace = lab.workspace / "configured-workspace"
    alternate_workspace.mkdir()
    homes = {"argument": lab.directory / "requested-codex-home", "environment": lab.directory / "inherited-codex-home",
             "default": lab.home / ".codex"}
    home = homes[home_source]
    previous = {}
    for source, directory in homes.items():
        directory.mkdir(exist_ok=True)
        config = directory / "config.toml"
        config.write_text('approval_policy = "on-request"\napprovals_reviewer = "auto_review"\n'
                          'sandbox_mode = "workspace-write"\n[features]\nhooks = true\n'
                          f'[mcp_servers.fixture_only]\ncommand = "offline-mcp-{source}"\n', encoding="utf-8")
        hooks = directory / "hooks.json"
        hooks.write_text(json.dumps({"hooks": {"Stop": [{"hooks": [
            {"type": "command", "command": f"offline-hook-{source}"},
        ]}]}}), encoding="utf-8")
        for path in (config, hooks):
            previous[path] = sha256(path.read_bytes()).hexdigest()
    if home_source == "default":
        del lab.env["CODEX_HOME"]
    else:
        lab.env["CODEX_HOME"] = str(homes["environment"])
    version = "0.172.7" if explicit else CODEX_VERSION
    native_opening = opening(lab, workspace=alternate_workspace)
    hello = native_opening[1]["send"]["result"]
    hello["userAgent"] = hello["userAgent"].replace(CODEX_VERSION, version)
    hello["codexHome"] = str(home)
    expected = native_opening[4]["send"]["result"]
    expected["thread"]["cliVersion"] = version
    native_opening[5]["send"]["params"]["thread"]["cliVersion"] = version
    start = turn_steps(before_reply="written", before_started="bound")
    if explicit:
        settings = frame("explicit-effort-settings", workspace=alternate_workspace)
        start.insert(2, {"send": settings})
        observed = settings["params"]["threadSettings"]
        observed.update(model=options["model"], effort=options["reasoning_effort"])
        expected_config = {
            **observed, "reasoningEffort": observed["effort"], "sandbox": observed["sandboxPolicy"],
        }
    else:
        expected_config = expected
    text = FINAL_TEXT + "\n" + "离线记录🙂\n" * 450
    lab.peers.plan("codex", [
        {"gate": "before-initialize"}, *native_opening, *start,
        {"gate": "started"},
        *final_turn(lab, text=text, hints=[
            *agent_message_steps(text="commentary-only", phase="commentary"),
            *agent_message_steps(text="partial-only", phase="partial_answer", item_id="offline-partial"),
            *agent_message_steps(text="other thread", thread_id=WRONG_THREAD, turn_id=WRONG_TURN),
        ]),
    ])
    trace = NativeTrace(lab, launch="codex")
    mcp = connect(lab, codex=True, codex_home=home if home_source == "argument" else None, env=trace.env | {
        "CHANCERY_PEER_CODEX_VERSION": version, "CHANCERY_PEER_WITNESS_CODEX_HOME": "1",
    })
    rpc = mcp.begin_call("dispatch", provider="codex", request_key="native-defaults",
                         workspace=str(alternate_workspace), instruction="phase one input", **options)
    receipt = accepted(mcp.receive_call(rpc), "codex")
    task = receipt["task_id"]
    launch = trace.wait("before-launch")
    assert launch["argv"] == ["app-server", "--listen", "stdio://"]
    assert receipt["turn_id"] is None and receipt["acceptance"] == "accepted"
    assert not trace.events("process-start") and not lab.peers.events("codex")
    assert_committed_admission(lab, receipt)
    assert call_record(mcp, rpc)["operation_id"] == receipt["operation_id"]
    admitted = mcp.call("status", task_id=task)
    assert admitted["write_status"] == "not_started" and admitted["native_start_evidence"] is None
    assert not business_frames(lab)

    trace.release("before-launch")
    lab.peers.wait_gate("codex", "before-initialize")
    witnessed = lab.peers.wait_for("codex", lambda row: row["event"] == "codex_home")
    assert witnessed["home"] == str(home)
    assert witnessed["files"] == {path.name: checksum for path, checksum in previous.items() if path.parent == home}
    lab.peers.release("codex", "before-initialize")
    lab.peers.wait_gate("codex", "written")
    written = codex_head(mcp, receipt, lambda head: head.get("write_status") == "written")
    assert written["native_start_evidence"] is None and written["prompt_terminal"] is False
    [request] = native_calls(lab, "turn/start")
    assert request["params"]["clientUserMessageId"]
    assert "phase one input" in [item["text"] for item in request["params"]["input"]]
    if explicit:
        assert request["params"]["model"] == options["model"] and request["params"]["effort"] == "low"
    else:
        [read] = native_calls(lab, "thread/read")
        assert read["params"] == {"threadId": THREAD_ID, "includeTurns": False}
        [observed] = [row["message"]["result"]["thread"] for row in lab.peers.events("codex")
                      if row["event"] == "send" and row["message"].get("id") == read["id"]]
        assert request["params"]["model"] == observed["model"] == expected["model"]
        assert request["params"]["effort"] == observed["reasoningEffort"] == expected["reasoningEffort"]
    [thread] = native_calls(lab, "thread/start")
    no_overrides = {"approvalPolicy", "approvalsReviewer", "sandbox", "sandboxPolicy", "config", "dynamicTools",
                    "mcpServers", "hooks", "model"}
    assert no_overrides.isdisjoint(thread["params"])
    assert no_overrides.isdisjoint(request["params"].keys() - {"model"})
    assert thread["params"]["cwd"] == str(alternate_workspace)

    lab.peers.release("codex", "written")
    lab.peers.wait_gate("codex", "bound")
    assert mcp.call("wait", task_id=task, seconds=0)["native_start_evidence"] is None
    lab.peers.release("codex", "bound")
    lab.peers.wait_gate("codex", "started")
    started = codex_head(mcp, receipt, lambda row: row["native_start_evidence"] is not None)
    assert wait_original(mcp, started, "in_flight")["native_start_evidence"] == started["native_start_evidence"]

    lab.peers.release("codex", "started")
    end = codex_answer(mcp, receipt, text, limit=701)
    assert end["native_start_evidence"] == started["native_start_evidence"]
    start_record, terminal_record = assert_turn_originals(lab, mcp, end)
    for original in (start_record, terminal_record):
        [wire] = [row["message"] for row in lab.peers.events("codex") if row["event"] == "send"
                  and row["message"].get("method") == original["method"]
                  and row["message"]["params"]["threadId"] == THREAD_ID]
        for field in ("id", "status", "startedAt", "completedAt", "itemsView", "error"):
            assert original["params"]["turn"][field] == wire["params"]["turn"][field]
    configured = details(mcp, task, "configuration")
    assert configured["requested"]["explicit"] == options
    for public, native in {"model": "model", "reasoning_effort": "reasoningEffort"}.items():
        assert configured["thread_settings"][public]["value"] == expected_config[native]
        assert configured["effective"][public]["value"] == expected_config[native]
    assert {path: sha256(path.read_bytes()).hexdigest() for path in previous} == previous
    assert mcp.close() == 0
    assert len(business_frames(lab)) == 1
    clean_codex_ledgers(lab, connections=(1,))


@pytest.mark.parametrize("fault", ["initialize-error", "malformed-initialize", "paginated-rejected"])
def test_protocol_failure_leaves_original_operation_and_no_fallback(lab, fault):
    steps = initialize_steps()
    if fault == "initialize-error":
        steps = [steps[0], {"send": {"error": {"code": -32600, "message": "unsupported handshake"}},
                            "reply_to": "initialize"}]
    elif fault == "malformed-initialize":
        steps = [steps[0], {"send": {"result": {"userAgent": None}}, "reply_to": "initialize"}]
    else:
        steps += [
            {"recv": {"method": "thread/start"}, "capture_id": "setup"},
            {"send": {"error": frame("experimental-required")["error"]}, "reply_to": "setup"},
        ]
    steps[-1]["fault"] = fault
    lab.peers.plan("codex", steps)
    trace = NativeTrace(lab)
    mcp = connect(lab, codex=True, env=trace.env)
    receipt, args = begin_codex(mcp, lab)
    head = codex_head(mcp, receipt, lambda body: bool(body.get("diagnostic")), wait=True)
    assert head["native_start_evidence"] is None and head["prompt_terminal"] is False
    assert head["write_status"] in {"not_started", "not_written"}
    evidence = details(mcp, receipt["task_id"], "diagnostics")
    assert evidence["diagnostic"] == head["diagnostic"]
    assert evidence["diagnostic"]["code"] in ("native_protocol_unsupported", "native_rpc_error")
    same = mcp.call("dispatch", **args)
    assert same["replayed"] and same["operation_id"] == receipt["operation_id"]
    assert mcp.close() == 0
    assert [(row["provider"], row["argv"]) for row in trace.events("process-attempt")
            if not row["version_probe"]] == [("codex", ["app-server", "--listen", "stdio://"])]
    assert not business_frames(lab)
    clean_codex_ledgers(lab, connections=(1,))


def test_same_thread_followup_and_restart_with_historical_answer(lab):
    inherited = {"model": "offline-inherited-model", "reasoningEffort": "low"}
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *final_turn(lab, text="first complete"),
    ])
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN),
        *final_turn(lab, turn_id=SECOND_TURN, text="second complete", prior_turns=([terminal_turn()],)),
    ], settings=inherited)
    mcp = connect(lab, codex=True)
    first, _ = begin_codex(mcp, lab, model="offline-inherited-model", reasoning_effort="low")
    first_head = codex_answer(mcp, first, "first complete")
    assert mcp.close() == 0
    mcp = connect(lab, codex=True)
    second_args = {"task_id": first["task_id"], "request_key": "codex-second", "instruction": "second instruction"}
    second = accepted(mcp.call("followup", **second_args), "codex")
    assert second["acceptance"] == "accepted"
    second_head = codex_answer(mcp, second, "second complete", turn_id=SECOND_TURN)
    assert first_head["turn_id"] != second_head["turn_id"]
    assert pages(mcp, "result", task_id=first["task_id"], turn_id=first_head["turn_id"])[1] == "first complete"
    assert mcp.close() == 0
    third_text = "after process restart"
    history = history_steps(lab.workspace, turns=[[terminal_turn(SECOND_TURN)], [terminal_turn()]], items={
        TURN_ID: [[final_item("first complete")]],
        SECOND_TURN: [[final_item("second complete", turn_id=SECOND_TURN)]],
    })
    history[0]["respond_to"]["send"]["result"]["thread"].update(inherited)
    plan_codex_resume(lab, [
        *history,
        *turn_steps(turn_id=WRONG_TURN, label="after-restart"),
        *final_turn(lab, turn_id=WRONG_TURN, text=third_text,
                    prior_turns=([terminal_turn(SECOND_TURN)], [terminal_turn()])),
    ], connection=3, settings=inherited)
    recovered = connect(lab, codex=True)
    old = recovered.call("followup", **second_args)
    assert old["replayed"] and old["operation_id"] == second["operation_id"]
    assert wait_original(recovered, first_head)["prompt_terminal"] is True
    assert pages(recovered, "result", task_id=first["task_id"],
                 turn_id=first_head["turn_id"])[1] == "first complete"
    third = accepted(recovered.call("followup", **(second_args | {
        "request_key": "codex-after-restart", "instruction": "third instruction",
    })), "codex")
    final = codex_answer(recovered, third, third_text, turn_id=WRONG_TURN,
                         on_status=codex_followup_check(lab, third, connection=3))
    assert len({first_head["turn_id"], second_head["turn_id"], final["turn_id"]}) == 3
    assert recovered.close() == 0
    assert len(native_calls(lab, "thread/start")) == 1
    for connection in (2, 3):
        assert native_calls(lab, "thread/start", connection=connection) == []
        assert [req["params"]["threadId"] for req in native_calls(lab, "thread/resume", connection=connection)] == [THREAD_ID]
        assert [row["method"] for row in lab.peers.received("codex", connection=connection)
                if row.get("method") in {"thread/resume", "turn/start"}] == ["thread/resume", "turn/start"]
    sent = [req for connection in (1, 2, 3) for req in native_calls(lab, "turn/start", connection=connection)]
    assert [req["params"]["threadId"] for req in sent] == [THREAD_ID] * 3
    assert len({req["params"]["clientUserMessageId"] for req in sent}) == 3
    assert [(req["params"]["model"], req["params"]["effort"]) for req in sent] == [
        ("offline-inherited-model", "low"),
    ] * 3
    clean_codex_ledgers(lab, connections=(1, 2, 3))


def original_write_identity(mcp, lab, receipt, frame):
    action = prompt_action(mcp, receipt)
    [binding] = db_read(lab, """
        SELECT t.task_id,o.operation_id,b.turn_id,json_extract(b.native_scope,'$[2]'),
               json_extract(b.binding,'$.client_user_message_id'),json_extract(b.binding,'$.prompt_rpc_id'),
               a.action_id,a.phase,a.attempt,lower(hex(a.fingerprint))
        FROM operation o JOIN task t ON t.id=o.task JOIN turn b ON b.op=o.id JOIN action a ON a.op=o.id
        WHERE o.operation_id=? AND a.kind='prompt'
    """, (receipt["operation_id"],))
    task, op, turn, thread, message, rpc, action_id, phase, attempt, wire_sha = binding
    assert (task, op) == (receipt["task_id"], receipt["operation_id"])
    assert action["action_id"] == action_id and turn == mcp.call("status", task_id=task)["turn_id"]
    assert phase == "attempting" and attempt == 1
    assert (thread, message) == (frame["params"]["threadId"], frame["params"]["clientUserMessageId"])
    assert type(rpc) is type(frame["id"]) and rpc == frame["id"]
    assert wire_sha == sha256(encode(frame)).hexdigest() and thread == THREAD_ID
    return action


@pytest.mark.parametrize("fault", ["zero", "partial", "receipt"])
def test_turn_start_byte_boundary_has_a_durable_identity_and_never_replays(lab, fault):
    trace = NativeTrace(lab, write={
        "provider": "codex", "match": {"method": "turn/start"},
        "mode": "pause" if fault == "receipt" else fault, "prefix_bytes": 19 if fault == "partial" else 0,
    }, receipt=fault == "receipt")
    steps = opening(lab)
    if fault == "receipt":
        steps += [*turn_steps(before_reply="before-native-ack"), *final_turn(lab)]
    elif fault == "partial":
        steps += [{"gate": "end-damaged-connection"}, {"exit": 17, "fault": "end-partial-codex-transport"}]
    lab.peers.plan("codex", steps)
    mcp = connect(lab, codex=True, env=trace.env)
    receipt, args = begin_codex(mcp, lab, key=f"bytes-{fault}")
    write = trace.wait("before-write")
    frame = write["frame"]
    port = "codex", write["child_pid"]
    before = trace.streams()[port]
    assert not native_calls(lab, "turn/start")
    action = original_write_identity(mcp, lab, receipt, frame)
    trace.release("before-write")

    if fault == "receipt":
        cut = trace.wait("receipt-fault")["record"]
        lab.peers.wait_gate("codex", "before-native-ack")
        assert cut["action_id"] == action["action_id"] and cut["frame"]["write_status"] == "written"
        assert db_read(lab, "SELECT phase FROM action WHERE action_id=?", (action["action_id"],)) == [("attempting",)]
        assert native_calls(lab, "turn/start") == [frame]
        trace.release("receipt-fault")
        held = codex_head(mcp, receipt, lambda row: row["write_status"] == "written")
        assert not held["prompt_terminal"]
        assert wait_original(mcp, held, "in_flight")["write_status"] == "written"
        lab.peers.release("codex", "before-native-ack")
        after = codex_answer(mcp, receipt)
        expected = "written"
    else:
        cut = trace.wait("write-fault")
        expected = "not_written" if fault == "zero" else "unknown"
        if fault == "partial":
            lab.peers.wait_gate("codex", "end-damaged-connection")
            lab.peers.release("codex", "end-damaged-connection")
            ended = lab.peers.wait_for("codex", lambda row: row.get("fault") == "end-partial-codex-transport")
            assert ended["code"] == 17
        after = codex_head(mcp, receipt, lambda row: row.get("observation_end_basis")
                           and row["write_status"] == expected, wait=True)
        assert not after["prompt_terminal"] and after["native_start_evidence"] is None
        assert after["native_prompt_send_unknown"] is (fault == "partial")
        bucket = "completed" if fault == "zero" else "unknown"
        assert wait_original(mcp, after, bucket)["write_status"] == expected
        assert cut["frame"] == frame and cut["written"] == (0 if fault == "zero" else 19)
        assert trace.streams()[port] == before + bytes.fromhex(cut["prefix_hex"])
        assert not native_calls(lab, "turn/start")

    saved = prompt_action(mcp, receipt)
    assert (saved["action_id"], saved["attempt"], after["write_status"]) == (action["action_id"], 1, expected)
    assert db_read(lab, "SELECT lower(hex(fingerprint)) FROM action WHERE action_id=?",
                   (action["action_id"],)) == [(sha256(encode(frame)).hexdigest(),)]
    replay = mcp.call("dispatch", **args)
    assert replay["replayed"] and ref(replay) == ref(after)
    assert prompt_action(mcp, receipt) == saved
    assert mcp.close() == 0
    assert len(trace.events("process-start")) == 1
    assert len(business_frames(lab)) == int(fault == "receipt")


def history_exchanges(lab, connection, method):
    requests = {}
    for event in lab.peers.events("codex", connection=connection):
        message = event.get("message", {})
        rpc_id = message.get("id")
        key = type(rpc_id), rpc_id
        if event["event"] == "recv" and message.get("method") == method:
            requests[key] = message
        elif event["event"] == "send" and key in requests and ("result" in message or "error" in message):
            yield requests.pop(key), message


def action_receipt(lab, action):
    [(receipt,)] = db_read(lab, "SELECT receipt FROM action WHERE action_id=?", (action["action_id"],))
    return json.loads(receipt)


def wait_for_history_projection(lab, mcp, original, *, connection, method, kind, reason, select_reply):
    """Link a typed wire exchange to an original and the later saved decision."""
    def find():
        exchanges = [reply for request, reply in history_exchanges(lab, connection, method)
                     if request["params"]["threadId"] == THREAD_ID and select_reply(request["params"], reply)]
        if not exchanges:
            return None
        head = mcp.call("status", task_id=original["task_id"])
        assert ref(head) == ref(original)
        stage = head["progress"].get("stage", {})
        if kind == "answer":
            selected = stage.get("native_answer", {})
            matches = selected.get("reason") == reason and head["final"] is False
        else:
            selected = stage.get("native_history", {})
            matches = selected.get("code") == reason
        if not matches or not selected:
            return None
        if digest := selected.get("sha256"):
            assert any(sha256(source_text(_inbound_evidence(method, reply)).encode()).hexdigest() == digest
                       for reply in exchanges), selected
        return head

    return eventually(find, bool, timeout=8)


@pytest.mark.parametrize(("match", "diagnostic"), [
    ("unique", None), ("zero", "native_turn_association_missing"),
    ("duplicate", "native_turn_association_ambiguous"), ("wrong-envelope", "native_history_invalid"),
    ("unmaterialized", "native_rpc_error"), ("page-error", "native_rpc_error"),
])
def test_written_before_binding_resolves_only_unique_input_via_paginated_history(lab, match, diagnostic):
    lab.peers.plan("codex", [
        *opening(lab),
        # An opening RPC timeout can trigger read-only checks before the old service exits.
        *history_steps(lab.workspace, turns=[[]], items={TURN_ID: [[]]}),
        turn_steps()[0], {"mark": "drop-turn-reply", "fault": "turn-start-reply-lost"},
    ])
    trace = NativeTrace(lab)
    original = connect(lab, codex=True, env=trace.env)
    receipt, args = begin_codex(original, lab)
    lab.peers.wait_for("codex", lambda event: event.get("fault") == "turn-start-reply-lost")
    original_port = "codex", trace.wait("process-start")["child_pid"]
    [request] = native_calls(lab, "turn/start")
    message_id = request["params"]["clientUserMessageId"]
    assert isinstance(message_id, str) and message_id
    before = codex_head(original, receipt, lambda body: body.get("write_status") == "written")
    saved = prompt_action(original, receipt)
    original_write = action_receipt(lab, saved)
    assert before["native_start_evidence"] is None
    replay_before = original.call("dispatch", **args)
    assert replay_before["replayed"] and ref(replay_before) == ref(before)
    input_item = user_item(message_id, text=args["instruction"], item_id="recovery-input")
    other = user_item("some-other-client-id", text=args["instruction"], item_id="historical-input")
    recovered_item = ({"turnId": WRONG_TURN, "item": input_item} if match == "wrong-envelope"
                      else other if match == "zero" else input_item)
    if match == "unmaterialized":
        unavailable = frame("history-not-materialized", thread_id=THREAD_ID)["error"]
        recovery = [
            *history_steps(lab.workspace),
            respond_to("thread/turns/list", {"threadId": THREAD_ID, "itemsView": "notLoaded"},
                       {"error": unavailable}, fault="history-not-materialized"),
        ]
    else:
        earlier = input_item | {"id": "first-matching-input"} if match == "duplicate" else other
        faults = {TURN_ID: {2: {"code": -32602, "message": "missing recovery page"}}} if match == "page-error" else None
        recovery = history_steps(
            lab.workspace, turns=[[terminal_turn(WRONG_TURN)], [terminal_turn()]],
            items={WRONG_TURN: [[earlier]], TURN_ID: [[user_item("other-first-page")], [recovered_item, final_item()]]},
            item_page_errors=faults,
        )
    # The original native reply is withheld while the service is alive. End
    # that service before publishing the next peer's plan.
    assert original.kill() < 0
    lab.peers.wait_for("codex", lambda event: event["event"] == "exit")
    lab.peers.plan("codex", [*initialize_steps(), *recovery], connection=2)
    recovered = connect(lab, codex=True, env=trace.env)

    if match == "unique":
        head = codex_answer(recovered, receipt)
        evidence = codex_record(lab, head, head["native_start_evidence"]["native_record_ref"],
                                peer_connection=2, history=True)
        assert evidence["method"] == "thread/turns/list"
        assert any(entry["id"] == TURN_ID for entry in evidence["frame"]["result"]["data"])
    else:
        method = "thread/turns/list" if match == "unmaterialized" else "thread/items/list"
        head = wait_for_history_projection(
            lab, recovered, before, connection=2, method=method, kind="diagnostic", reason=diagnostic,
            select_reply=lambda params, response: (
                response.get("error") == unavailable if match == "unmaterialized"
                else params["turnId"] == TURN_ID and bool(params.get("cursor"))
                and ("error" in response) == (match == "page-error")
            ),
        )
        assert head["acceptance"] == "accepted" and head["native_prompt_send_unknown"] is False
        assert not head["prompt_terminal"] and not head["final"]
        assert head["native_start_evidence"] is None and head["write_status"] == "written"
        codex_head(recovered, receipt, lambda body: body.get("state") == "unknown")
        waited = wait_original(recovered, head, "unknown")
        assert waited["operation_id"] == receipt["operation_id"]
        assert (waited["acceptance"], waited["write_status"]) == (head["acceptance"], "written")
        for section in ("answer", "configuration", "actions", "turns", "diagnostics",
                        "resource", "projection", "observation", "stderr"):
            page = recovered.call("result", task_id=head["task_id"], section=section)
            assert ref(page) == ref(head)
            assert page["acceptance"] == head["acceptance"] and page["write_status"] == "written"
            assert page["native_prompt_send_unknown"] is False
        [turn] = details(recovered, receipt["task_id"], "turns", turn_id=before["turn_id"])
        assert ref(turn) == ref(before) and turn["native_turn_id"] is None

    after = prompt_action(recovered, receipt)
    assert (after["action_id"], after["attempt"], after["phase"]) == (saved["action_id"], 1, "sent")
    assert action_receipt(lab, after) == original_write
    replay = recovered.call("dispatch", **args)
    assert replay["replayed"] and ref(replay) == ref(head)
    assert prompt_action(recovered, receipt) == after
    assert recovered.close() == 0
    assert len(business_frames(lab)) == 1
    queues = native_calls(lab, "thread/turns/list", connection=2)
    assert queues and all(row["params"]["threadId"] == THREAD_ID for row in queues)
    requested_items = [row["params"] for row in native_calls(lab, "thread/items/list", connection=2)]
    if match in {"unique", "zero", "duplicate"}:
        assert {TURN_ID, WRONG_TURN} <= {params["turnId"] for params in requested_items}
    read_only = {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}
    for port, stream in trace.streams().items():
        assert port[0] == "codex"
        methods = [json.loads(line)["method"] for line in stream.splitlines()]
        if port == original_port:
            assert methods.count("turn/start") == 1 and methods.count("thread/start") == 1
            assert set(methods) <= read_only | {"thread/start", "turn/start"}
        else:
            assert set(methods) <= read_only
    clean_codex_ledgers(lab, connections=(1, 2))


def test_second_mcp_reads_the_live_original_but_cannot_operate_it(lab):
    trace = NativeTrace(lab)
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "keep-native-writer-live"}, *final_turn(lab),
    ])
    owner = connect(lab, codex=True, env=trace.env)
    receipt, _ = begin_codex(owner, lab)
    writer = active_turn(owner, receipt)
    lab.peers.wait_gate("codex", "keep-native-writer-live")
    reader = connect(lab, codex=True, env=trace.env)
    before = trace.traffic()
    task = receipt["task_id"]
    assert ref(reader.call("status", task_id=task)) == ref(writer)
    refused(reader.call("followup", task_id=task, request_key="second-writer", instruction="wrong owner"),
            "owner_conflict")
    refused(reader.call("cancel", task_id=task), "owner_conflict")
    assert not reader.call("status", task_id=task)["prompt_terminal"]
    assert trace.traffic() == before

    lab.peers.release("codex", "keep-native-writer-live")
    end = codex_answer(owner, receipt)
    assert ref(wait_original(reader, end)) == ref(writer)
    assert reader.close() == owner.close() == 0
    assert [row["provider"] for row in trace.events("process-start")] == ["codex"]
    assert len(business_frames(lab)) == 1
    clean_codex_ledgers(lab, connections=(1,))


def start_competing_writer(lab):
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace), *turn_steps(),
        {"gate": "competing-native-writer"}, *final_turn(lab, text="other writer's original round"),
    ], connection=2)
    competitor = peer_client.start(lab)
    peer_client.initialize(competitor)
    peer_client.request(competitor, "thread/resume", {
        "threadId": THREAD_ID, "cwd": str(lab.workspace), "excludeTurns": True,
    }, "acquire-thread")
    assert peer_client.reply(competitor, "acquire-thread")["result"]["thread"]["id"] == THREAD_ID
    peer_client.begin_turn(competitor)
    peer_client.start_turn_events(competitor)
    lab.peers.wait_gate("codex", "competing-native-writer", connection=2)
    return competitor


def finish_competing_writer(lab, competitor):
    lab.peers.release("codex", "competing-native-writer", connection=2)
    while (event := peer_client.read(competitor))["method"] != "turn/completed":
        assert event["params"].get("threadId") == THREAD_ID
    assert event["params"]["threadId"] == THREAD_ID and event["params"]["turn"]["id"] == TURN_ID
    competitor.finish()
    return event["params"]["turn"]


def test_native_owner_conflict_is_received_while_another_writer_is_still_alive(lab):
    trace = NativeTrace(lab)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(turn_id=WRONG_TURN),
                            *final_turn(lab, turn_id=WRONG_TURN)])
    first = connect(lab, codex=True, env=trace.env)
    receipt, _ = begin_codex(first, lab, instruction="original installed writer")
    original = codex_answer(first, receipt, turn_id=WRONG_TURN)
    assert first.close() == 0

    # The saved writer really exited. A separate offline process now owns the native
    # thread, so a legitimate resume attempt can receive C's active-writer error.
    competitor = start_competing_writer(lab)
    history = history_steps(lab.workspace, other_process=True, turns=[[
        terminal_turn(status="interrupted", completed_at=False), terminal_turn(WRONG_TURN),
    ]], items={TURN_ID: [[user_item(peer_client.CLIENT_ID)]], WRONG_TURN: [[final_item(turn_id=WRONG_TURN)]]})
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace, conflict=True),
        # The conflict can be reported without consulting optional history for either turn.
        *(step | {"optional_reply": True} for step in history),
    ], connection=3)

    second = connect(lab, codex=True, env=trace.env)
    attempted = accepted(second.call("followup", task_id=receipt["task_id"], request_key="rival-present",
                                     instruction="next original operation"), "codex")
    refused_head = codex_head(second, attempted,
                              lambda body: (body.get("diagnostic") or {}).get("code") == "native_owner_conflict")
    assert_native_owner_conflict(lab, connection=3)
    assert competitor.child.poll() is None
    assert not refused_head["prompt_terminal"] and refused_head["write_status"] == "not_written"
    assert not native_calls(lab, "turn/start", connection=3)
    assert not native_calls(lab, "turn/interrupt", connection=3)
    saved = wait_original(second, original)

    finish_competing_writer(lab, competitor)

    # Retain both local operation bindings after the competing native turn completes.
    assert not second.call("status", task_id=receipt["task_id"])["prompt_terminal"]
    assert ref(wait_original(second, original)) == ref(original)
    page, answer = pages(second, "result", task_id=original["task_id"], turn_id=original["turn_id"])
    assert ref(page) == ref(original) and page["final"] is True and answer == FINAL_TEXT
    turns = details(second, original["task_id"], "turns", turn_id=original["turn_id"])
    [old] = [row for row in turns if row["turn_id"] == original["turn_id"]]
    assert old["native_turn_id"] == WRONG_TURN
    assert wait_original(second, original)["terminal_basis"] == saved["terminal_basis"]
    assert second.close() == 0
    owner_pid = next(row["pid"] for row in lab.peers.events("codex") if row["event"] == "start")
    for (_, pid), stream in trace.streams().items():
        if pid != owner_pid:
            assert {json.loads(line)["method"] for line in stream.splitlines()} <= {
                "initialize", "initialized", "thread/resume", "thread/read", "thread/turns/list", "thread/items/list",
            }
    clean_codex_ledgers(lab, connections=(1, 2, 3))


def test_completed_foreign_history_cannot_supply_the_original_terminal(lab):
    lab.peers.plan("codex", [*opening(lab), *turn_steps(turn_id=WRONG_TURN)])
    first = connect(lab, codex=True)
    receipt, _ = begin_codex(first, lab)
    original = codex_head(first, receipt, lambda head: head.get("native_start_evidence"))
    start = codex_record(lab, original, original["native_start_evidence"]["native_record_ref"])
    assert (start["thread_id"], start["native_turn_id"]) == (THREAD_ID, WRONG_TURN)
    prompt = prompt_action(first, receipt)
    original_write = action_receipt(lab, prompt)
    assert first.kill() < 0
    lab.peers.wait_for("codex", lambda event: event["event"] == "exit")
    # This case isolates attribution from the foreign history.
    leave_original_process_unverified(lab, original)

    competitor = start_competing_writer(lab)
    foreign = terminal_turn()
    own = terminal_turn(WRONG_TURN, status="interrupted", completed_at=False)
    query = {"threadId": THREAD_ID, "itemsView": "notLoaded"}
    answer = {"result": {"data": [foreign, own], "nextCursor": None, "backwardsCursor": None}}
    items = {WRONG_TURN: [[]], TURN_ID: [[final_item("other writer's original round")]]}
    lab.peers.plan("codex", [
        *initialize_steps(),
        *history_steps(lab.workspace, other_process=True, items=items),
        {"recv": {"method": "thread/turns/list", "params": query}, "capture_id": "updated-turns"},
        {"gate": "foreign-writer-still-active"},
        {"send": answer, "reply_to": "updated-turns"},
        respond_to("thread/turns/list", query, answer) | {"optional_reply": True},
    ], connection=3)
    with observe_codex_history(lab, original, connection=3, gate="foreign-writer-still-active") as observer:
        assert competitor.child.poll() is None
        completed = finish_competing_writer(lab, competitor)
        assert foreign["status"] == completed["status"] == "completed"
        assert foreign["completedAt"] == completed["completedAt"] and completed["completedAt"] is not None
        lab.peers.release("codex", "foreign-writer-still-active", connection=3)

    # This raw page contains the external terminal. The diagnostic proves it was
    # inspected while reconciling the originally bound local operation.
    wait_for_history_projection(
        lab, observer, original, connection=3, method="thread/turns/list", kind="diagnostic",
        reason="native_history_terminal_unconfirmed",
        select_reply=lambda _, response: response.get("result") == answer["result"],
    )
    codex_head(observer, original, lambda body: body.get("state") == "unknown")
    waited = wait_original(observer, original, "unknown")
    assert not waited["prompt_terminal"] and waited["terminal_kind"] is waited["stop_reason"] is None
    [stored] = details(observer, original["task_id"], "turns")
    assert ref(stored) == ref(original) and stored["native_turn_id"] == WRONG_TURN
    assert stored.get("terminal_ref") is None
    retained = prompt_action(observer, receipt)
    assert retained == prompt and retained["phase"] == "sent"
    assert action_receipt(lab, retained) == original_write
    assert observer.close() == 0
    assert [(provider, connection) for provider, connection, _ in business_frames(lab)] == [("codex", 1), ("codex", 2)]
    clean_codex_ledgers(lab, connections=(1, 2, 3))


def test_bound_interrupted_history_without_native_timestamp_remains_unknown(lab):
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(),
        {"mark": "owner-observation-ends", "fault": "leave-bound-original-unfinished"},
    ])
    first = connect(lab, codex=True)
    receipt, _ = begin_codex(first, lab)
    original = active_turn(first, receipt)
    lab.peers.wait_for("codex", lambda row: row.get("fault") == "leave-bound-original-unfinished")
    assert first.kill() < 0
    lab.peers.wait_for("codex", lambda row: row["event"] == "exit")
    # The history alone still lacks proof when there is no saved writer identity.
    leave_original_process_unverified(lab, original)
    history = history_steps(lab.workspace, other_process=True,
                            turns=[[terminal_turn(status="interrupted", completed_at=False)]], items={TURN_ID: [[]]})
    lab.peers.plan("codex", [*initialize_steps(), *history], connection=2)
    recovered = connect(lab, codex=True)
    wait_for_history_projection(
        lab, recovered, original, connection=2, method="thread/turns/list", kind="diagnostic",
        reason="native_history_terminal_unconfirmed",
        select_reply=lambda _, response: any(
            turn["id"] == TURN_ID and turn["status"] == "interrupted" and turn["completedAt"] is None
            for turn in response.get("result", {}).get("data", [])
        ),
    )
    codex_head(recovered, original, lambda body: body.get("state") == "unknown")
    waited = wait_original(recovered, original, "unknown")
    assert waited["observation_ended"] is True
    assert waited["observation_end_basis"]["reason"] == "owner_lease_unavailable"
    assert not waited["prompt_terminal"] and waited["terminal_kind"] is waited["stop_reason"] is None
    rejected = recovered.call("followup", task_id=receipt["task_id"], request_key="unsettled-original",
                              instruction="new operation after the kill")
    refused(rejected, "operation_unsettled")
    assert ref(rejected) == ref(original)
    assert not native_calls(lab, "thread/resume", connection=2)
    assert recovered.close() == 0
    assert len(business_frames(lab)) == 1
    clean_codex_ledgers(lab, connections=(1, 2))


@pytest.mark.parametrize("race", [False, True], ids=["interrupt-confirmed", "natural-finish-first"])
def test_cancel_empty_ack_and_wrong_turn_are_not_confirmation(lab, race):
    interrupt = {"recv": {"method": "turn/interrupt", "params": {"threadId": THREAD_ID, "turnId": TURN_ID}},
                 "capture_id": "interrupt"}
    if race:
        conclusion = [*final_turn(lab, text="natural result won"),
                      {"send": {"error": frame("no-active-turn")["error"]}, "reply_to": "interrupt",
                       "fault": "native-already-completed"}]
    else:
        interrupted = frame("turn-interrupted", thread_id=THREAD_ID, turn_id=TURN_ID)
        marker = agent_message_steps(text="Original round still running", phase="commentary")[-1]
        conclusion = [
            {"send": {"result": {}}, "reply_to": "interrupt"},
            {"send": frame("turn-interrupted", thread_id=THREAD_ID, turn_id=WRONG_TURN),
             "fault": "wrong-turn-interrupt"},
            marker,
            {"gate": "before-original-interrupted"},
            *history_steps(lab.workspace, turns=[[interrupted["params"]["turn"]]], items={TURN_ID: [[]]}),
            {"send": interrupted},
        ]
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), interrupt, *conclusion,
                            {"gate": "retire-cancel-writer"}, {"exit": 0}])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    started = codex_head(mcp, receipt, lambda head: head.get("native_start_evidence"))
    rpc = mcp.begin_call("cancel", task_id=receipt["task_id"])
    if not race:
        lab.peers.wait_gate("codex", "before-original-interrupted")
        assert any(row.get("message") == marker["send"] for row in lab.peers.events("codex"))
        pending = codex_head(mcp, receipt, lambda head: head.get("cancel_requested") is True)
        assert not pending["prompt_terminal"] and not pending["native_stop_confirmed"]
        lab.peers.release("codex", "before-original-interrupted")
    cancel = mcp.receive_call(rpc)
    terminal = codex_head(mcp, receipt, lambda body: body.get("prompt_terminal") is True, wait=True)
    assert terminal["turn_id"] == started["turn_id"]
    assert terminal["native_start_evidence"] == started["native_start_evidence"]
    assert terminal["terminal_kind"] == ("completed" if race else "cancelled")
    if race:
        assert terminal["state"] == terminal["stop_reason"] == "completed"
        assert terminal["native_stop_confirmed"] is False
        [(request, response)] = history_exchanges(lab, 1, "turn/interrupt")
        assert request["params"]["turnId"] == TURN_ID
        assert "no active turn to interrupt" in response["error"]["message"]
        answer = codex_answer(mcp, receipt, "natural result won")
        assert ref(answer) == ref(started)
    else:
        assert terminal["state"] == "cancelled" and terminal["stop_reason"] == "interrupted"
        assert terminal["native_stop_confirmed"] is True and terminal["final"] is False
    assert ref(cancel) == ref(terminal)
    task = receipt["task_id"]
    lab.peers.release("codex", "retire-cancel-writer")
    retired(lab, mcp, task)
    closed = mcp.call("close", task_id=task)
    assert ref(closed) == ref(terminal) and closed["task_closed"] and not closed["replayed"]
    assert closed["native_close"] == "unconfirmed" and not closed["native_session_closed"]
    replay = mcp.call("close", task_id=task)
    assert ref(replay) == ref(closed) and replay["task_closed"] and replay["replayed"]
    assert replay["native_close"] == closed["native_close"]
    fenced = mcp.call("followup", task_id=task, request_key="after-close", instruction="do not reopen")
    refused(fenced, "recovery_unavailable")
    assert fenced["reason"] == "task_closed"
    assert mcp.close() == 0
    assert [frame["method"] for _, _, frame in business_frames(lab)] == ["turn/start", "turn/interrupt"]
    clean_codex_ledgers(lab, connections=(1,))


def assert_items_page_error_was_sent(lab, error):
    fault = lab.peers.wait_for(
        "codex", lambda row: row["event"] == "send" and row["message"].get("error") == error,
    )
    requests = {}
    issued_cursors = set()
    for row in lab.peers.events("codex"):
        message = row.get("message", {})
        rpc = message.get("id")
        key = type(rpc), rpc
        if row["event"] == "recv" and message.get("method") == "thread/items/list":
            if (message["params"]["threadId"], message["params"]["turnId"]) == (THREAD_ID, TURN_ID):
                requests[key] = message["params"]
        elif row["event"] == "send" and key in requests:
            params = requests.pop(key)
            if row["seq"] == fault["seq"]:
                assert params.get("cursor") in issued_cursors, (params, issued_cursors)
                return
            if params.get("cursor") is None and (cursor := message.get("result", {}).get("nextCursor")):
                issued_cursors.add(cursor)
    pytest.fail(f"items error was not paired with a request for the original turn: {fault}")


@pytest.mark.parametrize("cold", [False, True], ids=["live-summary", "cold-history"])
def test_only_complete_native_history_can_certify_the_final_answer(lab, cold):
    body = "分页补读的原答🙂" * 120
    final = final_item(body)
    progress = agent_message_steps(text="working", item_id="progress", phase="commentary")
    terminal = terminal_turn()
    terminal["itemsView"] = "notLoaded" if cold else "summary"
    if cold:
        steps = [{"mark": "lose-before-terminal", "fault": "history-only-disconnect"}]
    else:
        steps = [
            *progress,
            *history_steps(lab.workspace, items={TURN_ID: [[progress[-1]["send"]["params"]["item"]], [final], [final]]}),
            {"send": {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal}}},
        ]
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *steps])
    original = connect(lab, codex=True)
    receipt, _ = begin_codex(original, lab, key="paged-native-answer")
    if cold:
        lab.peers.wait_for("codex", lambda row: row.get("fault") == "history-only-disconnect")
        head = active_turn(original, receipt)
        assert head["answer_characters"] == 0 and not head["final"]
        assert original.kill() < 0
        lab.peers.wait_for("codex", lambda row: row["event"] == "exit")
        lab.peers.plan("codex", [
            *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal]],
                                               items={TURN_ID: [[user_item("historical-input")], [final], [final]]},
                                               other_process=True),
        ], connection=2)
        mcp = connect(lab, codex=True)
    else:
        mcp = original
    end = codex_answer(mcp, receipt, body, limit=49)
    assert end["answer_characters"] == len(body)
    connection = 2 if cold else 1
    pages_read = []
    cursor = None
    for request, response in history_exchanges(lab, connection, "thread/items/list"):
        params = request["params"]
        assert (params["threadId"], params["turnId"]) == (THREAD_ID, TURN_ID)
        if params.get("cursor") == cursor and "result" in response:
            pages_read.append(response["result"])
            cursor = pages_read[-1]["nextCursor"]
            if cursor is None:
                break
    assert len(pages_read) == 3 and cursor is None
    assert all(page["data"][0]["item"] == final for page in pages_read[1:])
    assert all(body not in json.dumps(row.get("message"), ensure_ascii=False)
               for row in lab.peers.events("codex") if row["event"] == "send"
               and row["message"].get("method") in {"item/agentMessage/delta", "item/completed", "turn/completed"})
    if cold:
        basis = end["terminal_basis"]
        proof = {**basis["source_ref"], "source": "codex_app_server", "method": basis["event"], "sha256": basis["sha256"]}
        source = codex_record(lab, end, proof, peer_connection=2, history=True)
        [historical] = source["frame"]["result"]["data"]
        assert source["method"] == "thread/turns/list"
        assert all(historical[key] == terminal[key] for key in ("id", "status", "completedAt", "itemsView"))
    assert mcp.close() == 0
    assert len(business_frames(lab)) == 1
    clean_codex_ledgers(lab, connections=(1, 2) if cold else (1,))


@pytest.mark.parametrize("defect", ["conflicting-final", "missing-phase", "only-partial",
                                    "incomplete-page", "wrong-history-turn", "wrong-thread-final"])
def test_terminal_does_not_certify_incomplete_or_wrong_final_text(lab, defect):
    streamed = "live content"
    item = final_item(streamed)
    pages_for_turn = [[item]]
    page_errors = None
    if defect == "conflicting-final":
        pages_for_turn = [[item | {"text": "different historical content"}]]
    elif defect == "missing-phase":
        pages_for_turn = [[item | {"phase": None}]]
    elif defect == "only-partial":
        pages_for_turn = [[item | {"phase": "partial_answer"}]]
    elif defect == "wrong-history-turn":
        pages_for_turn = [[{"turnId": WRONG_TURN, "item": item}]]
    elif defect == "incomplete-page":
        pages_for_turn = [[user_item("unrelated-id")], [item]]
        page_errors = {2: {"code": -32602, "message": "missing history page"}}
    if defect == "wrong-thread-final":
        foreign = agent_message_steps(text=streamed, thread_id=WRONG_THREAD, turn_id=TURN_ID)
        foreign[-1]["fault"] = "final-item-from-wrong-thread"
        steps = [
            *foreign,
            *history_steps(lab.workspace, items={TURN_ID: [[]]}),
            {"send": {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal_turn()}}},
        ]
    else:
        steps = final_turn(lab, text=streamed, history=pages_for_turn, history_page_errors=page_errors)
    if not page_errors:
        for step in steps:
            rule = step.get("respond_to")
            if rule and rule["recv"]["method"] == "thread/items/list":
                step["fault"] = defect
    if defect in ("missing-phase", "only-partial"):
        phase = pages_for_turn[0][0]["phase"]
        for step in steps:
            supplied = step.get("send", {}).get("params", {})
            if supplied.get("item", {}).get("type") == "agentMessage":
                supplied["item"]["phase"] = phase
            for candidate in supplied.get("turn", {}).get("items", []):
                candidate["phase"] = phase
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *steps])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    end = codex_head(mcp, receipt, lambda body: body.get("prompt_terminal"), wait=True)
    assert end["stop_reason"] == "completed"
    if page_errors:
        assert_items_page_error_was_sent(lab, page_errors[2])
    reason = {
        "conflicting-final": "native_answer_source_conflict",
        "missing-phase": "native_answer_phase_or_text_unknown",
        "only-partial": "native_final_answer_missing",
        "incomplete-page": "native_rpc_error",
        "wrong-history-turn": "native_history_invalid",
        "wrong-thread-final": "native_final_answer_missing",
    }[defect]
    outcome = wait_for_history_projection(
        lab, mcp, end, connection=1, method="thread/items/list", kind="answer", reason=reason,
        select_reply=lambda params, response: params["turnId"] == TURN_ID and (
            response.get("error") == page_errors[2] if page_errors else "result" in response
        ),
    )
    assert outcome["final"] is False
    waited = wait_original(mcp, end, "in_flight" if page_errors else "completed")
    page = mcp.call("result", task_id=end["task_id"], turn_id=end["turn_id"], section="answer")
    assert page["source"] == "answer" and ref(page) == ref(end)
    unseparated = defect in {"missing-phase", "only-partial"}
    if unseparated:
        assert page["text"] == streamed
    else:
        assert page["text"] == "" and page["snapshot_sha256"] is None
    assert mcp.close() == 0

    for observation in (waited, page):
        assert observation["final"] is False
        attribution = observation["answer_attribution"]
        if not page_errors:
            assert attribution["reason"] == reason
    assert len(business_frames(lab)) == 1
    clean_codex_ledgers(lab, connections=(1,))


@pytest.mark.parametrize("error_reported", [True, False])
def test_native_failed_stop_preserves_original_error_without_a_final_answer(lab, error_reported):
    terminal = terminal_turn(status="failed")
    native_error = {"message": "offline native fault", "codexErrorInfo": "other", "additionalDetails": None}
    terminal["error"] = native_error if error_reported else None
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(),
        *history_steps(lab.workspace, turns=[[terminal]], items={TURN_ID: [[]]}),
        {"send": {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": terminal}},
         "fault": "native-failed-terminal"},
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    end = codex_head(mcp, receipt, lambda body: body.get("prompt_terminal"), wait=True)
    assert end["state"] == end["stop_reason"] == "failed"
    assert end["terminal_kind"] == "failed" and end["final"] is False
    assert wait_original(mcp, end)["native_start_evidence"] == end["native_start_evidence"]
    original = details(mcp, end["task_id"], "turns", turn_id=end["turn_id"])
    [turn] = original
    assert ref(turn) == ref(end)
    _, stopped = assert_turn_originals(lab, mcp, end)
    if error_reported:
        assert stopped["params"]["turn"]["error"] == native_error
    assert turn["terminal_kind"] == "failed"
    assert wait_original(mcp, end)["terminal_basis"] == end["terminal_basis"]
    assert mcp.close() == 0
    assert len(business_frames(lab)) == 1
    clean_codex_ledgers(lab, connections=(1,))


def single_writer_resume(workspace):
    request, success = resume_steps(workspace)
    _, conflict = resume_steps(workspace, conflict=True)
    return [request, success | {"single_writer": {"conflict": conflict["send"], "source": conflict["source"]}}]


def assert_native_owner_conflict(lab, *, connection):
    [(request, reply)] = history_exchanges(lab, connection, "thread/resume")
    assert request["params"]["threadId"] == THREAD_ID
    assert reply["error"] == frame("second-writer-conflict", thread_id=THREAD_ID)["error"]


@pytest.mark.parametrize("held, release", [
    ("output", "normal"),
    ("tool", "normal"),
    ("approval", "kill"),
    ("idle", "normal"),
    ("tool", "kill-with-orphan"),
])
def test_native_single_writer_arbitrates_followups(lab, held, release):
    if release == "kill-with-orphan" and process_identity(os.getpid()) is None:
        pytest.skip("The test needs a verifiable process identity to observe and retire its orphan")
    binary = Path(__file__).resolve().parents[1] / "peers" / "codex_single_writer.py"
    env = {"CHANCERY_SINGLE_WRITER_LOCK": str(lab.directory / "native-writer.lock")}
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab)])
    original_owner = connect(lab, codex=True)
    receipt, _ = begin_codex(original_owner, lab)
    original = codex_answer(original_owner, receipt)
    assert original_owner.close() == 0

    activity = []
    if held != "idle":
        activity.extend(turn_steps(turn_id=WRONG_TURN))
    if held == "output":
        activity.extend(agent_message_steps(turn_id=WRONG_TURN, phase="commentary"))
    if held == "tool":
        activity.append({"send": {"method": "item/started", "params": {
            "threadId": THREAD_ID, "turnId": WRONG_TURN,
            "item": {"type": "commandExecution", "id": "sleep", "status": "inProgress", "command": "sleep 20"},
        }}, "spawn_orphan_tool": release == "kill-with-orphan"})
    if held == "approval":
        activity.append(callback_step("command-request", workspace=lab.workspace, turn_id=WRONG_TURN))
    lab.peers.plan("codex", [
        *initialize_steps(), *single_writer_resume(lab.workspace), *activity,
        {"gate": "writer-still-holds-thread"}, {"exit": 0},
    ], connection=2)
    lab.peers.plan("codex", [*initialize_steps(), *single_writer_resume(lab.workspace)], connection=3)
    holder = WireClient(lab.start(binary, *peer_client.APP_SERVER, env=env))
    orphan = None
    try:
        peer_client.initialize(holder)
        peer_client.request(holder, "thread/resume", {
            "threadId": THREAD_ID, "cwd": str(lab.workspace), "excludeTurns": True,
        }, "holder-resume")
        assert peer_client.reply(holder, "holder-resume")["result"]["thread"]["id"] == THREAD_ID
        if held != "idle":
            peer_client.begin_turn(holder)
            assert peer_client.reply(holder, 1)["result"]["turn"]["id"] == WRONG_TURN
        lab.peers.wait_gate("codex", "writer-still-holds-thread", connection=2)
        if release == "kill-with-orphan":
            tool = lab.peers.wait_for("codex", lambda row: row["event"] == "orphan_tool_started", connection=2)
            orphan = verify_peer_child(tool["pid"], holder.child.pid)

        reader = connect(lab, "--codex-binary", binary, env=env)
        args = dict(task_id=receipt["task_id"], request_key="writer-present", instruction="new synthetic input")
        rejected = accepted(reader.call("followup", **args), "codex")
        blocked = codex_head(reader, rejected, lambda head: head.get("write_status") == "not_written")
        assert blocked["diagnostic"]["code"] == "native_owner_conflict" and not blocked["prompt_terminal"]
        assert_native_owner_conflict(lab, connection=3)
        assert holder.child.poll() is None
        assert len(native_calls(lab, "thread/resume", connection=3)) == 1
        assert not [row for row in business_frames(lab) if row[1] == 3]
        replay = reader.call("followup", **args)
        assert replay["provider"] == "codex" and replay["replayed"] and replay["operation_id"] == rejected["operation_id"]

        if release == "normal":
            lab.peers.release("codex", "writer-still-holds-thread", connection=2)
            holder.child.stdin.close()
            assert holder.child.wait(timeout=5) == 0
        else:
            holder.child.kill()
            assert holder.child.wait(timeout=5) == -signal.SIGKILL
        if orphan is not None:
            assert process_exit_state(orphan) is ProcessExit.ALIVE
        lab.peers.plan("codex", [
            *initialize_steps(), *single_writer_resume(lab.workspace),
            *turn_steps(turn_id=SECOND_TURN), *final_turn(lab, turn_id=SECOND_TURN),
        ], connection=4)
        next_operation = accepted(reader.call("followup", **(args | {"request_key": "writer-released"})), "codex")
        assert next_operation["operation_id"] != rejected["operation_id"]
        new = codex_answer(reader, next_operation, turn_id=SECOND_TURN)
        assert ref(wait_original(reader, original)) == ref(original)
        assert new["turn_id"] != original["turn_id"]
        assert len(native_calls(lab, "thread/resume", connection=4)) == 1
        [(_, _, new_input)] = [row for row in business_frames(lab) if row[1] == 4]
        assert new_input["params"]["threadId"] == THREAD_ID
        assert len(native_calls(lab, "thread/resume", connection=3)) == 1
        assert reader.close() == 0
    finally:
        if orphan is not None:
            signal_verified_peer(orphan, signal.SIGTERM)
            eventually(lambda: process_exit_state(orphan), lambda state: state is ProcessExit.EXITED, timeout=4)


def test_codex_explicit_recovery_never_uses_process_census(lab):
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab)])
    first = connect(lab, codex=True)
    receipt, _ = begin_codex(first, lab)
    original = codex_answer(first, receipt)
    assert first.close() == 0
    probe = lab.directory / "no-census"
    probe.mkdir()
    witness = probe / "census-called"
    (probe / "sitecustomize.py").write_text(dedent(f"""
        from pathlib import Path
        from chancery.native import process

        def unexpected(*args, **kwargs):
            Path({str(witness)!r}).touch()
            raise AssertionError("the explicit writer path ran a process census")

        process._scan_stdio = unexpected
    """), encoding="utf-8")
    lab.peers.plan("codex", [*initialize_steps(), *resume_steps(lab.workspace), *turn_steps(turn_id=SECOND_TURN),
                            {"gate": "before-native-completion"}, *final_turn(lab, turn_id=SECOND_TURN)], connection=2)
    second = connect(lab, codex=True, env={"PYTHONPATH": str(probe)})
    task = receipt["task_id"]
    previous = details(second, task, "resource")["attachment"]
    assert previous["native_session_id"] == THREAD_ID
    new = accepted(second.call("followup", task_id=task, request_key="native-only", instruction="new input"), "codex")
    lab.peers.wait_gate("codex", "before-native-completion", connection=2)
    resource = details(second, task, "resource")
    assert resource["attached"] and resource["attachment"]["native_session_id"] == THREAD_ID
    assert resource["attachment"]["connection_id"] != previous["connection_id"]
    lab.peers.release("codex", "before-native-completion", connection=2)
    codex_answer(second, new, turn_id=SECOND_TURN)
    assert ref(wait_original(second, original)) == ref(original)
    assert second.close() == 0
    assert not witness.exists()
    assert [row["method"] for row in lab.peers.received("codex", connection=2)
            if row.get("method") in {"thread/resume", "turn/start"}] == ["thread/resume", "turn/start"]


@pytest.mark.parametrize("fault, code", [
    ("wrong-rpc-type", "native_rpc_timeout"),
    ("lost-reply", "native_rpc_timeout"),
    ("wrong-thread", "native_protocol_unsupported"),
    ("active", "native_turn_unsettled"),
    ("busy-at-write", "native_turn_unsettled"),
    ("stale-connection-at-write", "binding_mismatch"),
    ("stale-epoch-at-write", "stale"),
])
def test_codex_resume_and_first_business_byte_have_independent_guards(lab, fault, code):
    resume_active = fault == "active"
    if fault == "active":
        failed = terminal_turn(status="failed")
        failed["error"] = {"message": "offline original fault", "codexErrorInfo": "other", "additionalDetails": None}
        terminal = [
            *history_steps(lab.workspace, turns=[[failed]], items={TURN_ID: [[final_item()]]}),
            *agent_message_steps(text=FINAL_TEXT),
            {"send": {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": failed}},
             "fault": "native-failed-terminal"},
        ]
    else:
        terminal = final_turn(lab)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *terminal])
    first = connect(lab, codex=True)
    receipt, _ = begin_codex(first, lab)
    if fault == "active":
        original_turn = codex_head(
            first, receipt,
            lambda body: body.get("prompt_terminal"),
            wait=True,
        )
        assert original_turn["state"] == original_turn["terminal_kind"] == "failed"
    else:
        original_turn = codex_answer(first, receipt)
    writer_connection = details(first, receipt["task_id"], "resource")["attachment"]["connection_id"]
    assert first.close() == 0

    probe = lab.directory / "resume-gate"
    probe.mkdir()
    (probe / "sitecustomize.py").write_text(dedent(f"""
        from contextlib import contextmanager
        from chancery.tasks.codex import CodexDriver
        from chancery.tasks.modeb_controller import ModeBController

        original = CodexDriver.resume
        guard = ModeBController.codex_guard

        def short_resume(self, binding, **kwargs):
            if {fault!r} not in ("lost-reply", "wrong-rpc-type"):
                return original(self, binding, **kwargs)
            previous, self._rpc_timeout = self._rpc_timeout, .35
            try:
                return original(self, binding, **kwargs)
            finally:
                self._rpc_timeout = previous

        @contextmanager
        def owner_guard(self, binding):
            epoch, connection = self.epoch, self.native.connection_id
            if (binding and binding.action_id and binding.action_id in self._sends
                    and self.original is not None):
                if {fault!r} == "busy-at-write":
                    self.native._thread_status = "active"
                elif {fault!r} == "stale-connection-at-write":
                    self.native.connection_id = "retired-connection"
                elif {fault!r} == "stale-epoch-at-write":
                    self.epoch -= 1
            try:
                with guard(self, binding):
                    yield
            finally:
                self.epoch = epoch
                self.native.connection_id = connection

        CodexDriver.resume = short_resume
        ModeBController.codex_guard = owner_guard
    """), encoding="utf-8")
    request, reply = resume_steps(lab.workspace, active=resume_active)
    if fault == "lost-reply":
        steps = [request]
    elif fault == "wrong-rpc-type":
        steps = [request, {"send": reply["send"] | {"id": "2"}}]
    elif fault == "wrong-thread":
        reply["send"]["result"]["thread"]["id"] = WRONG_THREAD
        steps = [request, reply]
    else:
        steps = [request, reply]
    lab.peers.plan("codex", [*initialize_steps(), *steps], connection=2)
    second = connect(lab, codex=True, env={"PYTHONPATH": str(probe)})
    args = dict(task_id=receipt["task_id"], request_key="gated-resume", instruction="only on verified idle")
    followup = accepted(second.call("followup", **args), "codex")
    refused_head = codex_head(
        second, followup,
        lambda head: (
            head.get("operation_id") == followup["operation_id"]
            and head.get("write_status") == "not_written"
            and bool((head.get("diagnostic") or {}).get("code"))
        ),
    )
    assert refused_head["diagnostic"]["code"] == code and not refused_head["prompt_terminal"]
    if code == "native_turn_unsettled":
        original = wait_original(second, receipt)
        assert original["prompt_terminal"] is True
        assert original["state"] == ("failed" if fault == "active" else "completed")
        replay = second.call("followup", **args)
        assert replay["replayed"] is True and replay["operation_id"] == followup["operation_id"]
        evidence = replay["diagnostic"]
        assert "idle" in evidence["message"]
        assert "active" in evidence["message"]
        assert all(word in evidence["message"] for word in ("wait", "cancel", "new request_key"))
        assert evidence == refused_head["diagnostic"]
        diagnostic_page = details(second, receipt["task_id"], "diagnostics")
        assert diagnostic_page["diagnostic"] == evidence
    if fault in {"wrong-rpc-type", "lost-reply"}:
        lab.peers.wait_for(
            "codex", lambda row: row["event"] == "recv" and row["message"].get("method") == "thread/resume",
            connection=2,
        )
    assert len(native_calls(lab, "thread/resume", connection=2)) == 1
    assert [row for row in business_frames(lab) if row[1] != 1] == []
    if fault in {"wrong-rpc-type", "lost-reply", "wrong-thread"}:
        turns = details(second, receipt["task_id"], "turns", turn_id=original_turn["turn_id"])
        [previous] = [row for row in turns if row["turn_id"] == original_turn["turn_id"]]
        assert previous["connection_id"] == writer_connection
        lab.peers.plan("codex", [
            *initialize_steps(), *resume_steps(lab.workspace), *turn_steps(turn_id=SECOND_TURN),
            *final_turn(lab, turn_id=SECOND_TURN),
        ], connection=3)
        new = accepted(second.call("followup", **(args | {"request_key": "verified-resume"})), "codex")
        codex_answer(second, new, turn_id=SECOND_TURN)
        assert len(native_calls(lab, "thread/resume", connection=3)) == 1
        assert [row[1] for row in business_frames(lab)] == [1, 3]
    assert second.close() == 0


@pytest.mark.parametrize("damage", ["wrong-token", "wrong-inode", "missing"])
def test_untrusted_codex_lock_keeps_results_readable_but_refuses_new_write(lab, damage):
    from chancery.state.generation import open_state

    answer = "retained with bad lock"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab, text=answer)])
    owner = connect(lab, codex=True)
    admitted, args = begin_codex(owner, lab, key="completed-before-lock-damage")
    head = codex_answer(owner, admitted, answer)
    task = head["task_id"]
    assert owner.close() == 0

    # Task leases are ephemeral. Hold a real claim across the damaged task
    # lease so the second controller must not take over a live owner's turn.
    with open_state(lab.root) as state, state.leases.try_claim(task, "writer") as claim, \
            state.leases.try_acquire("task", task, claim=claim):
        lock = state.leases._path("task", task)
        original = lock.read_bytes()
        previous = lab.directory / "previous-task-lease"
        if damage == "wrong-token":
            data = json.loads(original)
            data["token"] = "f" * 32
            lock.write_text(json.dumps(data))
        else:
            lock.rename(previous)
            if damage == "wrong-inode":
                lock.write_bytes(original)
                lock.chmod(0o600)
                assert lock.stat().st_ino != previous.stat().st_ino
        try:
            reader = connect(lab, codex=True)
            assert pages(reader, "result", task_id=task, turn_id=head["turn_id"])[1] == answer
            replay = reader.call("dispatch", **args)
            assert replay["replayed"] and ref(replay) == ref(head)
            response = reader.call("followup", task_id=task, request_key="new-under-bad-lock",
                                   instruction="must not reach the native thread")
            assert response["code"] == "owner_conflict" and not response["this_call_may_have_sent"]
            assert not lab.peers.events("codex", connection=2)
            assert reader.close() == 0
        finally:
            if damage == "wrong-token":
                lock.write_bytes(original)
            else:
                previous.replace(lock)
