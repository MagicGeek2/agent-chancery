"""Run after A and B are connected on the same candidate snapshot."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3

import pytest

from fixtures.hosts.interaction_wire import waiting
from mcp_cases import (
    accepted, chunk, db_read, details, eventually, native_result, native_session,
    pages, plan_acp_resume, prompt, recorded_turn, ref, refused, retired, settled,
)
from peers.codex_frames import THREAD_ID, TURN_ID, completed_steps, history_steps, plan_codex_resume, turn_steps
from peers.control import startup_steps
from test_hosts import OTHER_THREAD, _Queue, _claude_call, _hook_event, _notification
from test_v024_codex_callbacks import callbacks, pending_callback, reply_args, verify_wire_reply
from test_v024_identity import assert_audited_family, assert_rejection
from tests.contract.test_v025_state import original_command
from v024_cases import (
    KNOWN_PROVIDERS, TOOLS, V026_PROVIDERS, action_ids, assert_committed_admission, business_frames, complete_acp, connect,
    dispatch_args, durable_admission, plan_acp, unchanged_admission, wait_original,
)
from v024_codex_cases import (
    SECOND_TURN, active_turn, begin_codex, codex_answer, codex_head, final_item, final_turn, native_calls, opening,
    successful_plan,
)
from v024_faults import NativeTrace


pytestmark = pytest.mark.v024("integration")


def _assert_published_tools(mcp, generation):
    tools = mcp.request("tools/list")["result"]["tools"]
    candidate = generation == "candidate"
    expected_names = TOOLS | {"steer", "list_delegates", "report_issue"} if candidate else TOOLS
    assert sorted(tool["name"] for tool in tools) == sorted(expected_names)

    if candidate:
        [delegates] = [tool for tool in tools if tool["name"] == "list_delegates"]
        assert delegates["annotations"]["readOnlyHint"] is True
        assert set(delegates["inputSchema"]["properties"]) == {"requested_name"}
        [report] = [tool for tool in tools if tool["name"] == "report_issue"]
        assert report["annotations"]["readOnlyHint"] is False
        assert set(report["inputSchema"]["required"]) == {"title", "category", "severity", "symptom", "impact"}
        assert set(report["inputSchema"]["properties"]) == {
            "title", "category", "severity", "symptom", "impact", "repro_hint", "fingerprint", "request_key",
            "evidence_refs",
        }

    schemas = {tool["name"]: tool["inputSchema"] for tool in tools}
    recorded = Path(__file__).resolve().parents[1] / "fixtures/tools.json"
    published = json.loads(recorded.read_text(encoding="utf-8"))["result"]["tools"]
    new_parameters = {"dispatch": ("permissions", "label", "progress_interval_seconds"),
                      "tasks": ("scope", "state_filter"),
                      "followup": ("model", "reasoning_effort")}
    new_sections = {"info": ("agents", "policy", "quota"), "result": ("usage", "transcript")}
    assert {tool["name"] for tool in published} == TOOLS
    for tool in published:
        name = tool["name"]
        expected = tool["inputSchema"]
        # The recorded fixture predates the addition of Codex.
        if name in {"dispatch", "info", "tasks"}:
            expected["properties"]["provider"]["enum"] = list(V026_PROVIDERS if candidate else KNOWN_PROVIDERS)
        schema = schemas[name]
        if candidate:
            properties = schema["properties"]
            if name == "wait":
                assert properties.pop("notification_offset") == {"type": "integer", "minimum": 0}
            if name in {"info", "tasks"}:
                view = properties.pop("view")
                assert view["enum"] == ["full", "summary"] and view["default"] == "full"
            if name == "info":
                assert properties.pop("refresh")["type"] == "boolean"
            for parameter in new_parameters.get(name, ()):
                properties.pop(parameter)
            if added := new_sections.get(name):
                section = properties["section"]
                assert set(added) <= set(section["enum"])
                section["enum"] = [value for value in section["enum"] if value not in added]
        assert schema == expected, name


@pytest.mark.parametrize("generation", ("v0.2.4", "candidate"))
def test_three_explicit_providers_keep_route_original_round_and_same_source(lab, record_property, request, generation):
    if generation == "v0.2.4":
        lab.command = request.getfixturevalue("original_command")
    for provider in ("kimi", "dsh"):
        plan_acp(lab, provider, f"route {provider}", answer=f"answer for {provider}")
    first_plan = [*opening(lab), *turn_steps(), *final_turn(lab, text="first Codex round")]
    second_plan = [
        *turn_steps(turn_id=SECOND_TURN, label="second-route"),
        *final_turn(lab, turn_id=SECOND_TURN, text="second Codex round"),
    ]
    if generation == "candidate":
        lab.peers.plan("codex", first_plan)
        plan_codex_resume(lab, second_plan)
    else:
        lab.peers.plan("codex", [*first_plan, *second_plan])
    mcp = connect(lab, codex=True)
    _assert_published_tools(mcp, generation)

    heads = {}
    for provider in ("kimi", "dsh"):
        _, heads[provider] = complete_acp(mcp, lab, provider, key="common-key", instruction=f"route {provider}")
    acp_source = mcp.call("info", section="source")
    codex_modules = {
        "chancery.tasks.codex", "chancery.tasks.codex_controller", "chancery.tasks.codex_projection",
        "chancery.tasks.observations", "chancery.native.codex",
        "chancery.native.codex.connection", "chancery.native.codex._wire_schema",
    }
    assert not codex_modules.intersection(row["module"] for row in acp_source["modules"])
    assert not acp_source["untracked_loaded_modules"]
    first, _ = begin_codex(mcp, lab, key="common-key", instruction="route Codex")
    original = codex_answer(mcp, first, "first Codex round")
    if generation == "candidate":
        retired(lab, mcp, first["task_id"])
    second = accepted(mcp.call("followup", task_id=first["task_id"], request_key="second",
                               instruction="same Codex native thread"), "codex")
    heads["codex"] = codex_answer(mcp, second, "second Codex round", turn_id=SECOND_TURN)
    if generation == "candidate":
        retired(lab, mcp, first["task_id"], epoch=2)
    before = {head["task_id"] for head in heads.values()}
    unfiltered = mcp.call("tasks")
    assert {item["task_id"] for item in unfiltered["tasks"]} == before
    info = mcp.call("info")
    expected_providers = V026_PROVIDERS if generation == "candidate" else KNOWN_PROVIDERS
    assert set(info["providers"]) == set(expected_providers)
    for provider, head in heads.items():
        [listed] = mcp.call("tasks", provider=provider)["tasks"]
        assert listed["task_id"] == head["task_id"] and listed["provider"] == provider
        current = mcp.call("status", task_id=head["task_id"])
        revision = current["revision"]
        assert mcp.call("status", task_id=head["task_id"], since_revision=revision) == {
            "unchanged": True, "revision": revision,
        }
        assert wait_original(mcp, head)["native_start_evidence"] == current["native_start_evidence"]

    all_heads = [*heads.values(), original]
    refs = [{field: head[field] for field in ("task_id", "operation_id", "turn_id")} for head in all_heads]
    mixed = mcp.call("wait", tasks=[*refs, refs[0]], seconds=1)
    assert {row["operation_id"] for row in mixed["completed"]} == {head["operation_id"] for head in all_heads}
    assert len(mixed["completed"]) == len(all_heads)
    assert not mixed["in_flight"] and not mixed["unknown"] and not mixed["needs_interaction"]
    assert {row["provider"] for row in mixed["completed"]} == set(KNOWN_PROVIDERS)
    assert pages(mcp, "result", task_id=first["task_id"], turn_id=original["turn_id"])[1] == "first Codex round"

    source = mcp.call("info", section="source")
    assert re.fullmatch("[0-9a-f]{64}", source["source_set_sha256"])
    assert not source["untracked_loaded_modules"], source
    paths = {module["module"]: module for module in source["modules"]}
    for name in codex_modules | {"chancery.tasks", "chancery.api.stdio"}:
        found = paths[name]
        assert sha256(Path(found["path"]).read_bytes()).hexdigest() == found["sha256"]
    record_property("source_set_sha256", source["source_set_sha256"])
    assert mcp.close() == 0
    assert [provider for provider, _, _ in business_frames(lab)] == ["kimi", "dsh", "codex", "codex"]
    connections = (1, 2) if generation == "candidate" else (1,)
    calls = [call for connection in connections for call in native_calls(lab, "turn/start", connection=connection)]
    assert [call["params"]["threadId"] for call in calls] == [THREAD_ID, THREAD_ID]
    if generation == "candidate":
        assert [call["params"]["threadId"] for call in native_calls(lab, "thread/resume", connection=2)] == [THREAD_ID]


def test_mixed_wait_distinguishes_unfinished_attention_and_historical_terminal(lab):
    dsh_session = native_session("dsh")
    kimi_session = native_session("kimi")
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=dsh_session), prompt(dsh_session, "old"),
        chunk("dsh", dsh_session, "Historical answer"), native_result("old", stopReason="end_turn"),
    ])
    plan_acp_resume(lab, "dsh", dsh_session, [
        prompt(dsh_session, "new"), {"gate": "dsh-active"}, native_result("new", stopReason="end_turn"),
    ])
    kimi_instruction, question, _ = recorded_turn("kimi-question", lab.workspace, kimi_session)
    [choice] = [step["recv"]["result"]["content"] for step in question
                if step.get("recv", {}).get("result", {}).get("action") == "accept"]
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=kimi_session), *question,
    ])
    lab.peers.plan("codex", [
        *opening(lab), *history_steps(lab.workspace), *turn_steps(), {"gate": "lose-codex-observation"},
        {"exit": 17, "fault": "mixed-wait-observation-end"},
    ])
    mcp = connect(lab, "--kimi-permission-mode", "default", codex=True, approve_legacy=True)
    previous = accepted(mcp.dispatch("dsh"), "dsh")
    historical = settled(mcp, previous["task_id"])
    current = accepted(mcp.call("followup", task_id=previous["task_id"], request_key="in-flight",
                                instruction="Next DSH round"), "dsh")
    lab.peers.wait_gate("dsh", "dsh-active", connection=2)
    in_flight = eventually(lambda: mcp.call("status", task_id=current["task_id"]),
                           lambda row: row.get("turn_id") and row["operation_id"] == current["operation_id"]
                           and row["write_status"] == "written")
    kimi = accepted(mcp.dispatch("kimi", instruction=kimi_instruction), "kimi")
    attention, pending = waiting(mcp, kimi["task_id"], "question")
    codex, _ = begin_codex(mcp, lab)
    live = active_turn(mcp, codex)
    lab.peers.wait_gate("codex", "lose-codex-observation")
    lab.peers.release("codex", "lose-codex-observation")
    ended = codex_head(mcp, codex, lambda body: body.get("observation_end_basis"), wait=True)
    assert ref(ended) == ref(live)
    groups = {"completed": historical, "in_flight": in_flight, "needs_interaction": attention, "unknown": ended}
    request = [ref(head) for head in groups.values()]
    batch = mcp.call("wait", tasks=[*request, request[0]], seconds=0)
    assert batch["wait_timed_out"] is False
    evidence_fields = ("provider", "state", "write_status", "native_start_evidence", "prompt_terminal", "terminal_kind",
                       "stop_reason", "final")
    optional_fields = ("pending_requests", "observation_end_basis")
    for bucket, head in groups.items():
        [found] = batch[bucket]
        assert ref(found) == ref(head)
        single = wait_original(mcp, head, bucket)
        for field in evidence_fields:
            assert found[field] == single[field] == head[field]
        for field in optional_fields:
            assert found.get(field) == single.get(field) == head.get(field)
        if bucket != "completed":
            one_task = mcp.call("wait", task_id=head["task_id"], seconds=0)
            assert ref(one_task) == ref(head)
            assert all(one_task[field] == found[field] for field in evidence_fields)
            assert all(one_task.get(field) == found.get(field) for field in optional_fields)
    [unknown] = batch["unknown"]
    assert unknown["observation_ended"] is True and unknown["reason"] == "observation_ended_without_prompt_terminal"
    assert unknown["observation_end_basis"] == ended["observation_end_basis"]
    assert batch["needs_interaction"][0]["pending_requests"] == [pending]
    assert batch["completed"][0]["prompt_terminal"] is True
    assert batch["completed"][0]["turn_id"] != in_flight["turn_id"]
    assert mcp.call("respond", task_id=attention["task_id"], request_id=pending["request_id"], content=choice)[
        "delivery"]["write_status"] == "written"
    lab.peers.release("dsh", "dsh-active", connection=2)
    assert settled(mcp, in_flight["task_id"])["turn_id"] == in_flight["turn_id"]
    assert settled(mcp, attention["task_id"])["turn_id"] == attention["turn_id"]
    assert mcp.close() == 0


@pytest.mark.parametrize(("given", "changed"), [
    ({"reasoning_effort": "low"}, {"reasoning_effort": "high"}),
    ({}, {"reasoning_effort": "low"}),
    ({"model": "offline-model-one"}, {"model": "offline-model-two"}),
    ({}, {"model": "offline-model-one"}),
], ids=["effort-change", "effort-omitted", "model-change", "model-omitted"])
def test_concurrent_same_key_and_model_or_effort_conflict(lab, given, changed):
    instruction = "shared request key and original body"
    lab.peers.plan("codex", successful_plan(lab, before_start="hold-original"))
    args = dispatch_args(lab, "codex", "same-v024-key", instruction, **given)
    trace = NativeTrace(lab, launch="codex")
    first, second = [connect(lab, codex=True, env=trace.env, observe_input=True) for _ in range(2)]
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as barrier, barrier:
        # Hold the shared writer while each service consumes a real MCP request.
        # The test never waits for a particular statement or transaction layout.
        barrier.execute("BEGIN IMMEDIATE")
        first_id = first.begin_call("dispatch", **args)
        second_id = second.begin_call("dispatch", **args)
        eventually(lambda: (first.unread_input(), second.unread_input()), lambda unread: unread == (0, 0))
        assert not db_read(lab, "SELECT operation_id FROM codex_operation WHERE request_key=?", (args["request_key"],))
        assert not trace.traffic()
    receipts = [first.receive_call(first_id), second.receive_call(second_id)]
    assert {row["replayed"] for row in receipts} == {True, False}, receipts
    assert ref(receipts[0]) == ref(receipts[1])
    assert receipts[0]["turn_id"] is None and receipts[1]["turn_id"] is None
    original = next(row for row in receipts if not row["replayed"])
    trace.wait("before-launch")
    assert_committed_admission(lab, original)
    stored = durable_admission(lab)
    before_conflict = trace.traffic()
    conflict = second.call("dispatch", **(args | changed))
    refused(conflict, "request_key_conflict")
    assert durable_admission(lab) == stored and trace.traffic() == before_conflict
    trace.release("before-launch")
    lab.peers.wait_gate("codex", "hold-original")
    assert len(native_calls(lab, "turn/start")) == 1
    assert [row["task_id"] for row in second.call("tasks")["tasks"]] == [original["task_id"]]
    lab.peers.release("codex", "hold-original")
    owner = first if original is receipts[0] else second
    done = codex_answer(owner, original)
    assert ref(first.call("dispatch", **args)) == ref(second.call("dispatch", **args)) == ref(done)
    assert first.close() == second.close() == 0
    assert len(business_frames(lab)) == 1
    assert len(trace.events("process-start")) == 1


@pytest.mark.parametrize("family", ["claude", "kimi", "dsh"])
def test_codex_is_a_legal_target_for_other_caller_families(lab, family):
    lab.peers.plan("codex", successful_plan(lab))
    mcp = connect(lab, family=family, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    assert codex_answer(mcp, receipt)["provider"] == "codex"
    assert mcp.close() == 0
    assert [provider for provider, _, _ in business_frames(lab)] == ["codex"]


def test_called_codex_reentry_rejects_its_family_but_can_delegate_acp_without_host_reminders(lab):
    queue = _Queue(lab, "direct")
    lab.peers.plan("codex", successful_plan(lab, before_start="inside-codex"))
    trace = NativeTrace(lab, write={"provider": "codex", "match": {"method": "turn/start"}, "mode": "pause"})
    origin = connect(lab, codex=True, env=trace.env)
    codex, args = begin_codex(origin, lab)
    task = codex["task_id"]
    trace.wait("before-write")
    assert db_read(lab, "SELECT thread_id,task_id FROM codex_callee_thread WHERE task_id=?", (task,)) == [
        (THREAD_ID, task),
    ]
    assert not native_calls(lab, "turn/start")
    queue.start(TURN_ID, thread=THREAD_ID)
    assert queue.stop(TURN_ID, thread=THREAD_ID) is None
    stopped = queue.hook("Interrupt", TURN_ID, thread=THREAD_ID)
    assert (stopped.returncode, stopped.stdout, stopped.stderr) == (0, "", "")
    assert not db_read(lab, "SELECT turn_id FROM codex_turn WHERE host_session=?", (THREAD_ID,))
    trace.release("before-write")
    lab.peers.wait_gate("codex", "inside-codex")
    eventually(lambda: db_read(lab, "SELECT native_turn_id FROM codex_task_turn WHERE task_id=?", (task,)),
               lambda rows: rows == [(TURN_ID,)])

    reentry = connect(lab, "--codex-desktop-notify", "--codex-queue-binary", queue.binary,
                      family="reentry", env=queue.env | trace.env, codex=True)
    meta = {"threadId": THREAD_ID}
    old_actions = action_ids(origin, task)
    boundary = trace.traffic()
    with unchanged_admission(lab):
        for key in ("one-more-codex", args["request_key"]):
            rpc = reentry.begin_call("dispatch", meta=meta, **(args | {"request_key": key}))
            record = assert_rejection(reentry, rpc, "codex", "codex")
            assert_audited_family(record, "codex", "handshake")
        followup = reentry.begin_call("followup", task_id=task, instruction="do not start another native turn",
                                      request_key="same-thread", meta=meta)
        assert_rejection(reentry, followup, "codex", "codex", task=task)
        assert action_ids(reentry, task) == old_actions
        assert [row["task_id"] for row in reentry.call("tasks")["tasks"]] == [task]
    assert trace.traffic() == boundary
    assert len(business_frames(lab)) == 1

    queue.start(TURN_ID, thread=THREAD_ID)
    for provider in ("kimi", "dsh"):
        text = f"called Codex to {provider}"
        plan_acp(lab, provider, text)
        request, _ = complete_acp(reentry, lab, provider, key=f"reentry-{provider}", instruction=text, meta=meta)
        observed = reentry.call("wait", task_id=request["task_id"], seconds=0, meta=meta)
        assert observed["prompt_terminal"] is True
        assert not observed.get("completion_notification", {}).get("notification_id")
    assert queue.stop(TURN_ID, thread=THREAD_ID) is None
    interrupted = queue.hook("Interrupt", TURN_ID, thread=THREAD_ID)
    assert (interrupted.returncode, interrupted.stdout, interrupted.stderr) == (0, "", "")
    assert not db_read(lab, "SELECT turn_id FROM codex_turn WHERE host_session=?", (THREAD_ID,))
    assert not db_read(lab, "SELECT ticket FROM host_subscription WHERE host='codex' AND host_session=?", (THREAD_ID,))
    assert not db_read(lab, "SELECT notification_id FROM host_delivery WHERE host_session=?", (THREAD_ID,))

    lab.peers.release("codex", "inside-codex")
    finish = codex_answer(origin, codex)
    viewed = reentry.call("wait", task_id=task, seconds=0, meta=meta)
    assert viewed["turn_id"] == finish["turn_id"] and viewed["prompt_terminal"]
    assert not viewed.get("completion_notification", {}).get("notification_id")
    queue.start("ordinary-desktop-control", thread=OTHER_THREAD)
    other_meta = {"threadId": OTHER_THREAD}
    observed = reentry.call("wait", task_id=task, seconds=0, meta=other_meta)
    assert ref(observed) == ref(finish)
    assert not db_read(lab, "SELECT ticket FROM host_subscription WHERE host_session=?", (OTHER_THREAD,))
    plan_acp(lab, "kimi", "desktop positive", connection=2)
    desktop, _ = complete_acp(reentry, lab, "kimi", key="desktop-positive", instruction="desktop positive",
                              connection=2, meta=other_meta)
    notice = queue.stop("ordinary-desktop-control", thread=OTHER_THREAD)
    assert notice is not None
    [shown] = _notification(reentry, notice, thread=OTHER_THREAD)["pending"]
    assert shown["task_id"] == desktop["task_id"] and shown["operation_id"] == desktop["operation_id"]
    assert origin.close() == reentry.close() == 0
    assert not queue.events()
    assert [provider for provider, _, _ in business_frames(lab)] == ["kimi", "kimi", "dsh", "codex"]


@pytest.mark.parametrize("trigger", ["completion", "completion-before-answer", "question", "nonblocking"])
def test_claude_wakeup_uses_codex_same_round_evidence(lab, trigger):
    answer_pending = trigger == "completion-before-answer"
    completion = trigger == "completion" or answer_pending
    if answer_pending:
        steps = [
            *opening(lab), *turn_steps(before_started="ready-for-hook"), *completed_steps(),
            {"gate": "answer-history"},
            *history_steps(lab.workspace, items={TURN_ID: [[final_item()]]}),
        ]
    elif completion:
        steps = successful_plan(lab, before_start="ready-for-hook")
    else:
        callback, answer = callbacks(lab, trigger)
        steps = [
            *opening(lab), *turn_steps(before_started="ready-for-hook"), *callback,
            {"recv": {"id": 0, "result": answer}}, *final_turn(lab),
        ]
    lab.peers.plan("codex", steps)
    mcp = connect(lab, "--claude-hook-wake", codex=True)
    receipt, post_tool = _claude_call(mcp, "dispatch", dispatch_args(lab, "codex", "claude-codex"), "toolu_v024")
    accepted(receipt, "codex")
    registered = receipt["claude_wakeup"]
    assert registered["state"] == "registered" and registered["fallback"] == "wait"
    assert registered["task_id"] == receipt["task_id"] and registered["operation_id"] == receipt["operation_id"]
    lab.peers.wait_gate("codex", "ready-for-hook")
    lab.peers.release("codex", "ready-for-hook")
    if answer_pending:
        lab.peers.wait_for(
            "codex", lambda row: row["event"] == "recv" and row["message"].get("method") == "thread/items/list",
        )
        pending = codex_head(mcp, receipt, lambda head: head.get("answer_pending") is True)
        assert pending["prompt_terminal"] is True and pending["final"] is False
        lab.peers.release("codex", "answer-history")
    # The real host path waits for its hook before reading the task.
    event = _hook_event(lab, post_tool)
    assert event["ref"]["task_id"] == receipt["task_id"] and event["ref"]["operation_id"] == receipt["operation_id"]
    if completion:
        assert event["event"] == "completed"
        assert (event["prompt_terminal"], event["terminal_kind"], event["stop_reason"]) == (
            True, "native_stop", "completed",
        )
        assert event["final"] is True
    else:
        assert event["event"] == "needs_interaction"
        _, pending = pending_callback(mcp, receipt, callback[-1]["send"]["method"])
        assert event["ref"]["request_id"] == pending["request_id"]
        if trigger == "nonblocking":
            assert event["blocking"] is False
        assert "code" not in mcp.call("respond", **reply_args(pending, receipt, trigger, answer))
    terminal = codex_answer(mcp, receipt)
    assert event["ref"]["turn_id"] == terminal["turn_id"]
    if completion:
        original = wait_original(mcp, event["ref"])
        assert original["final"] is True
        assert original["answer_attribution"]["state"] == "verified_final"
    assert mcp.close() == 0
    if not completion:
        verify_wire_reply(lab, 0, answer)
