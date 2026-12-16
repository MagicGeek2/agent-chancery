"""Caller identity and same-family guard at the public MCP ingress."""

from contextlib import closing
import json
import tomllib

import pytest

from chancery.state.generation import open_state
from tests.fixtures.modeb_policy import publish_fixture_policy
from fixtures.hosts.interaction_wire import callback, reply, update, waiting
from mcp_cases import accepted, eventually, native_recv, native_result, native_session, pages, prompt, refused, retired, settled
from peers.control import startup_steps
from v024_cases import (
    CLIENTS, KNOWN_PROVIDERS, action_ids, business_frames, call_record, complete_acp,
    connect, dispatch_args, durable_admission, initialize, plan_acp, unchanged_admission, wait_original,
)
from v024_faults import NativeTrace


pytestmark = pytest.mark.v024("b")


def assert_rejection(mcp, rpc, family, provider, *, task=None):
    reply = mcp.receive_call(rpc)
    refused(reply, "same_provider_delegation")
    assert reply["caller_family"] == family and reply["provider"] == provider
    if task is not None:
        assert reply["task_id"] == task
    record = call_record(mcp, rpc)
    assert record["output"].get("admitted") is not True
    return record


def assert_audited_family(record, family, source):
    identity = record["identity"]
    assert identity["caller_family"] == family and identity["caller_identity_source"] == source, record
    return identity


@pytest.mark.parametrize("family", ["codex", "kimi", "dsh"])
def test_direct_same_family_has_no_admission_or_native_process(lab, family):
    trace = NativeTrace(lab)
    mcp = connect(lab, family=family, env=trace.env)
    with unchanged_admission(lab):
        rpc = mcp.begin_call("dispatch", **dispatch_args(lab, family, "same-family"))
        record = assert_rejection(mcp, rpc, family, family)
        audit = assert_audited_family(record, family, "handshake")
        assert audit["client_info"]["name"] == CLIENTS[family]["clientInfo"]["name"]
        assert mcp.call("tasks")["tasks"] == []
        assert mcp.close() == 0
    assert not trace.traffic()
    assert not any(lab.peers.events(provider) for provider in KNOWN_PROVIDERS)


@pytest.mark.parametrize(("family", "target"), [
    ("claude", "kimi"), ("claude", "dsh"), ("codex", "kimi"), ("codex", "dsh"),
    ("kimi", "dsh"), ("dsh", "kimi"),
])
def test_legal_acp_dispatches_under_recorded_host_handshakes(lab, family, target):
    instruction = "legal cross-family marker"
    plan_acp(lab, target, instruction)
    trace = NativeTrace(lab)
    mcp = connect(lab, family=family, env=trace.env)
    before = durable_admission(lab)
    _, head = complete_acp(mcp, lab, target, key="cross-family", instruction=instruction)
    assert wait_original(mcp, head)["provider"] == target
    assert durable_admission(lab) != before
    assert [row["provider"] for row in trace.events("process-start")] == [target]
    assert any(json.loads(line).get("method") == "session/prompt"
               for stream in trace.streams().values() for line in stream.splitlines())
    assert mcp.close() == 0
    assert [provider for provider, _, _ in business_frames(lab)] == [target]


@pytest.mark.parametrize("family", ["kimi", "dsh"])
def test_same_family_guard_before_key_replay_and_followup_of_retained_task(lab, family):
    instruction = "already retained"
    next_instruction = "legal second turn"
    plan_acp(lab, family, instruction, followup=(next_instruction, "second answer"))
    trace = NativeTrace(lab)
    writer = connect(lab, family="claude", env=trace.env)
    first, _ = complete_acp(writer, lab, family, key="existing-key", instruction=instruction)
    task = first["task_id"]
    second = accepted(writer.call("followup", task_id=task, request_key="existing-followup",
                                  instruction=next_instruction), family)
    head = settled(writer, task)
    assert head["operation_id"] == second["operation_id"]
    retired(lab, writer, task, epoch=2)
    actions_before = action_ids(writer, task)
    sends_before = business_frames(lab)
    same_family = connect(lab, family=family, env=trace.env)
    boundary = trace.traffic()
    with unchanged_admission(lab):
        rpc = same_family.begin_call("dispatch", **dispatch_args(lab, family, "existing-key", instruction))
        assert_rejection(same_family, rpc, family, family)
        for key in ("existing-followup", "same-family-new-followup"):
            rpc = same_family.begin_call("followup", task_id=task, request_key=key, instruction=next_instruction)
            assert_rejection(same_family, rpc, family, family, task=task)
        status = same_family.call("status", task_id=task)
        assert status["operation_id"] == head["operation_id"]
        assert same_family.call("wait", task_id=task, seconds=0)["prompt_terminal"] is True
        fixed = wait_original(same_family, head)
        assert fixed["turn_id"] == head["turn_id"]
        assert pages(same_family, "result", task_id=task, turn_id=head["turn_id"])[1] == "second answer"
        assert action_ids(same_family, task) == actions_before
        assert len(same_family.call("tasks")["tasks"]) == 1
        assert same_family.close() == 0
    assert trace.traffic() == boundary
    assert writer.close() == 0
    assert business_frames(lab) == sends_before


@pytest.mark.parametrize("tag", ["codex", "kimi", "dsh"])
@pytest.mark.parametrize("handshake", ["missing", "unknown-name", "matching"])
def test_startup_tag_is_authoritative_with_compatible_client_identity(lab, tag, handshake):
    client_info = {
        "missing": None,
        "unknown-name": {"name": "generic-host", "version": "1"},
        "matching": CLIENTS[tag]["clientInfo"],
    }[handshake]
    mcp = connect(lab, tag=tag, ready=False)
    params = {"protocolVersion": "2025-11-25", "capabilities": {}}
    if client_info is not None:
        params["clientInfo"] = client_info
    initialize(mcp, params)
    rpc = mcp.begin_call("dispatch", **dispatch_args(lab, tag, "tag-rejection"))
    record = assert_rejection(mcp, rpc, tag, tag)
    audit = assert_audited_family(record, tag, "startup_label")
    assert audit.get("client_info", {}).get("name") == (client_info["name"] if client_info else None)
    assert mcp.call("tasks")["tasks"] == []
    assert mcp.close() == 0
    assert not business_frames(lab)


@pytest.mark.parametrize("missing", [None, {"name": "generic-host"}, {"name": ["kimi-code"]}],
                         ids=["absent", "unrecognized", "malformed-name"])
def test_unknown_host_can_write_and_is_audited_even_with_inherited_host_hints(lab, missing):
    instruction = "unknown identity still works"
    plan_acp(lab, "kimi", instruction)
    mcp = connect(lab, ready=False, env={
        "CODEX_THREAD_ID": "legacy-codex-thread", "CLAUDECODE": "1",
        "KIMI_CALLER_FAMILY": "kimi", "CHANCERY_CALLER_FAMILY": "kimi",
    })
    params = {"protocolVersion": "2025-11-25"}
    if missing is not None:
        params["clientInfo"] = missing
    initialize(mcp, params)
    rpc = mcp.begin_call("dispatch", **dispatch_args(lab, "kimi", "unknown-allowed", instruction),
                         meta={"caller_family": "kimi", "threadId": "host-only"})
    receipt = accepted(mcp.receive_call(rpc), "kimi")
    record = call_record(mcp, rpc)
    name = (missing or {}).get("name")
    reported = name if isinstance(name, str) else None
    source = "unknown_handshake" if reported else "missing_handshake"
    audit = assert_audited_family(record, "unknown", source)
    assert audit.get("client_info", {}).get("name") == reported
    assert record["class"] == "mutation" and record["operation_id"] == receipt["operation_id"]
    head = settled(mcp, receipt["task_id"])
    assert wait_original(mcp, head)["operation_id"] == receipt["operation_id"]
    assert [provider for provider, _, _ in business_frames(lab)] == ["kimi"]


@pytest.mark.parametrize("tag", [None, "kimi"])
def test_pre_initialize_identity_calls_are_refused_before_admission(lab, tag):
    mcp = connect(lab, tag=tag, ready=False)
    assert mcp.request("ping")["result"] == {}
    assert mcp.request("tools/list")["result"]["tools"]
    assert mcp.request("server/discover", {"_meta": CLIENTS["kimi"]})["error"]["code"] == -32601
    assert mcp.request("initialize", [CLIENTS["kimi"]])["error"]["code"] == -32602
    mcp.notify("notifications/initialized")
    with unchanged_admission(lab):
        calls = [
            ("dispatch", dispatch_args(lab, "kimi", "no-initialize-yet")),
            ("followup", {"task_id": "original", "request_key": "follow", "instruction": "next"}),
            ("steer", {"task_id": "original", "request_key": "steer", "instruction": "next"}),
            ("respond", {"task_id": "original", "request_id": "request", "action": "accept"}),
            ("cancel", {"task_id": "original"}),
            ("close", {"task_id": "original"}),
            ("info", {}),
            ("info", {"section": "agents", "provider": "kimi"}),
            ("list_delegates", {}),
            ("tasks", {"scope": "mine"}),
            ("wait", {"notification_id": "receipt", "seconds": 0}),
        ]
        pending = [mcp.begin_call(tool, **arguments) for tool, arguments in calls]
        init = mcp.begin("initialize", CLIENTS["kimi"])
        for rpc in pending:
            error = mcp.receive(rpc)["error"]
            assert error["code"] == -32002 and "not initialized" in error["message"]
        assert mcp.receive(init)["result"]["serverInfo"]["name"] == "agent-chancery"
        assert mcp.call("list_delegates", requested_name="Kimi")["requested"]["reason"] == "same_family"
        assert mcp.call("info", section="agents", provider="kimi")["route_facts"]["kimi"]["blocker"] == "same_family"
        rpc = mcp.begin_call("dispatch", **dispatch_args(lab, "kimi", "no-initialize-yet"))
        record = assert_rejection(mcp, rpc, "kimi", "kimi")
        identity = assert_audited_family(record, "kimi", "startup_label" if tag else "handshake")
        assert identity["client_info"]["name"] == CLIENTS["kimi"]["clientInfo"]["name"]
    assert mcp.close() == 0
    assert not business_frames(lab)


def test_first_valid_identity_fixed_for_connection_and_independent_for_next_connection(lab):
    mcp = connect(lab, ready=False)
    malformed = mcp.request("initialize", [CLIENTS["claude"]])
    assert malformed["error"]["code"] == -32602
    initialize(mcp, CLIENTS["dsh"])
    # The server may refuse repeat initialize or reply without changing the already fixed family.
    mcp.request("initialize", CLIENTS["claude"])
    rpc = mcp.begin_call("dispatch", **dispatch_args(lab, "dsh", "still-dsh"),
                         meta={"clientInfo": CLIENTS["claude"]["clientInfo"], "caller_family": "claude"})
    record = assert_rejection(mcp, rpc, "dsh", "dsh")
    assert_audited_family(record, "dsh", "handshake")
    mcp.close()
    plan_acp(lab, "dsh", "new connection")
    other = connect(lab, family="claude")
    complete_acp(other, lab, "dsh", key="still-dsh", instruction="new connection")
    assert len(business_frames(lab)) == 1


def test_conflicting_label_and_handshake_block_every_mutation_and_keep_reads(lab):
    with closing(open_state(lab.root)):
        publish_fixture_policy(lab.root, b'schema=1\n[permissions.kimi]\nallowed=["yolo", "default"]\n')
    dsh_session = native_session("dsh")
    kimi_session = native_session("kimi")
    choice = {"choice": "Blue"}
    question = callback(
        0, "elicitation/create", kimi_session, toolCallId="conflict-color", mode="form",
        message="Choose a color", requestedSchema={
            "type": "object", "properties": {"choice": {"type": "string", "enum": ["Blue"]}},
            "required": ["choice"],
        },
    )
    answer = reply(0, action="accept", content=choice)
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=kimi_session), prompt(kimi_session, "question"),
        question, answer, update(kimi_session, "tool_call_update", toolCallId="conflict-color", status="completed"),
        native_result("question", stopReason="end_turn"),
    ])
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=dsh_session), prompt(dsh_session, "active"),
        native_recv("session/cancel", {"sessionId": dsh_session}), native_result("active", stopReason="cancelled"),
    ])
    trace = NativeTrace(lab)
    writer = connect(lab, "--kimi-permission-mode", "default", env=trace.env)
    initial = accepted(writer.call("dispatch", **dispatch_args(lab, "dsh", "existing")), "dsh")
    task = initial["task_id"]
    active = eventually(lambda: writer.call("status", task_id=task),
                        lambda head: head.get("turn_id") and head.get("write_status") == "written")
    kimi = accepted(writer.call("dispatch", **dispatch_args(lab, "kimi", "pending-conflict")), "kimi")
    held, pending = waiting(writer, kimi["task_id"], "question")
    response = {"task_id": held["task_id"], "request_id": pending["request_id"], "content": choice}
    mcp = connect(lab, family="dsh", tag="codex", env=trace.env)
    boundary = trace.traffic()
    with unchanged_admission(lab):
        for tool, args in (
            ("dispatch", dispatch_args(lab, "dsh", "existing")),
            ("dispatch", dispatch_args(lab, "dsh", "denied-new-key")),
            ("followup", {"task_id": task, "request_key": "new", "instruction": "blocked"}),
            ("respond", response),
            ("cancel", {"task_id": task}),
            ("close", {"task_id": task}),
        ):
            rpc = mcp.begin_call(tool, **args)
            rejection = mcp.receive_call(rpc)
            refused(rejection, "caller_identity_conflict")
            assert "caller-family" in rejection["message"] or "client" in rejection["message"].lower()
            audit = assert_audited_family(call_record(mcp, rpc), "codex", "conflict")
            assert audit["handshake_caller_family"] == "dsh"

        assert mcp.call("status", task_id=task)["operation_id"] == active["operation_id"]
        assert not mcp.call("status", task_id=held["task_id"])["prompt_terminal"]
        assert wait_original(writer, active, "in_flight")["turn_id"] == active["turn_id"]
        [still_pending] = wait_original(writer, held, "needs_interaction")["pending_requests"]
        assert still_pending["request_id"] == pending["request_id"]
        assert {row["task_id"] for row in mcp.call("tasks")["tasks"]} == {task, held["task_id"]}
        assert mcp.close() == 0
    assert trace.traffic() == boundary

    assert writer.call("respond", **response)["write_status"] == "written"
    assert settled(writer, held["task_id"])["turn_id"] == held["turn_id"]
    assert writer.call("cancel", task_id=task)["operation_id"] == active["operation_id"]
    assert settled(writer, task, stop="cancelled")["turn_id"] == active["turn_id"]
    assert answer["recv"] in lab.peers.received("kimi")
    assert len(lab.peers.received("dsh", method="session/cancel")) == 1
    assert writer.close() == 0


@pytest.mark.parametrize("client", ["claude", "codex"])
def test_new_template_contains_explicit_caller_family_without_mutating_user_configuration(lab, client):
    generated = lab.cli("config", "--client", client, "--state-dir", lab.root)
    assert generated.returncode == 0, generated.stderr
    if client == "codex":
        args = tomllib.loads(generated.stdout)["mcp_servers"]["agent_chancery"]["args"]
    else:
        args = json.loads(generated.stdout.split("# .mcp.json", 1)[1])["mcpServers"]["agent_chancery"]["args"]
    assert args[args.index("--caller-family") + 1] == client
    assert args[0] == "serve" and args[args.index("--state-dir") + 1] == str(lab.root)
    assert all(not any(folder.iterdir()) for folder in (lab.home / ".claude", lab.home / ".codex"))
