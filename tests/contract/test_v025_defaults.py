"""§1.1 checks for default MCP behavior and v0.2.4 compatibility."""

import json
from pathlib import Path
from uuid import UUID, uuid4

from chancery.guide import render_handshake
from tests.contract.mcp_cases import (
    accepted, chunk, db_read, details, native_result, native_session, pages, prompt, refused, settled,
)
from tests.contract.test_hosts import _child_patch, _claude_call, _known_event
from tests.contract.v024_cases import connect, dispatch_args, plan_acp
from tests.contract.v024_codex_cases import begin_codex, codex_answer, final_turn, opening
from tests.fixtures.hosts.interaction_wire import update
from tests.peers.codex_frames import initialize_steps, thread_steps, turn_steps
from tests.peers.control import startup_steps


def test_codex_native_defaults_and_unsettled_followup(lab):
    omitted = ("sandbox", "sandboxPolicy", "approvalPolicy", "approvalsReviewer", "permissions")
    lab.peers.plan("codex", [
        *initialize_steps(), *thread_steps(lab.workspace, params_absent=omitted),
        *turn_steps(params_absent=omitted), {"gate": "active"}, *final_turn(lab),
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "active")
    refused(mcp.call("followup", task_id=receipt["task_id"], request_key="while-active",
                     instruction="There must be no second write"), "task_not_ready")
    lab.peers.release("codex", "active")
    codex_answer(mcp, receipt)
    [opened] = lab.peers.received("codex", method="thread/start")
    [started] = lab.peers.received("codex", method="turn/start")
    assert not (set(omitted) & opened["params"].keys())
    assert not (set(omitted) & started["params"].keys())


def test_no_inventory_keeps_the_default_handshake_and_dispatch(lab):
    env = _child_patch(lab, """
from contextlib import nullcontext
from chancery.agents import probe
probe.service_probe_storage = lambda *args: nullcontext()
""")
    mcp = connect(lab, tag="claude", env=env)
    assert mcp.greeting["instructions"] == render_handshake()
    for connection in (1, 2):
        session = native_session("kimi", str(connection))
        lab.peers.plan("kimi", [
            *startup_steps("kimi", lab.workspace, session_id=session), prompt(session, "work"),
            chunk("kimi", session, f"Answer {connection}"), native_result("work", stopReason="end_turn"),
        ], connection=connection)
        receipt = accepted(mcp.dispatch("kimi", key=f"old-configuration-{connection}"), "kimi")
        head = settled(mcp, receipt["task_id"])
        page, text = pages(mcp, "result", task_id=receipt["task_id"], turn_id=head["turn_id"], limit=5)
        assert text == f"Answer {connection}" and page["operation_id"] == receipt["operation_id"]


def test_missing_program_without_inventory_leaves_the_key_available(lab):
    path = lab.directory / "no-such-kimi"
    mcp = connect(lab, "--kimi-binary", path)
    args = dispatch_args(lab, "kimi", "retry-after-installation")
    error = mcp.call("dispatch", **args)
    refused(error, "provider_unavailable")
    assert error["reason"] == "program_missing"
    assert not mcp.call("tasks")["tasks"]
    assert not db_read(lab, "SELECT operation_id FROM operation WHERE request_key=?", (args["request_key"],))
    assert not lab.peers.events("kimi")

    path.symlink_to(Path(__file__).resolve().parents[1] / "peers" / "kimi")
    plan_acp(lab, "kimi", args["instruction"])
    receipt = accepted(mcp.call("dispatch", **args), "kimi")
    assert settled(mcp, receipt["task_id"])["state"] == "completed"
    replay = mcp.call("dispatch", **args)
    assert replay["operation_id"] == receipt["operation_id"] and replay["replayed"] is True


def test_default_tasks_scope_pages_the_whole_root(lab):
    other_workspace = lab.directory / "other-project"
    other_workspace.mkdir()
    first = connect(lab, family="claude")
    second = connect(lab, family="codex")
    expected = []
    for index in range(22):
        provider, owner, workspace = (
            ("kimi", first, lab.workspace) if index % 2 == 0 else ("dsh", second, other_workspace)
        )
        number = index // 2 + 1
        session = native_session(provider, str(number))
        lab.peers.plan(provider, [
            *startup_steps(provider, workspace, session_id=session),
            prompt(session, "one"), chunk(provider, session, "Offline answer"),
            native_result("one", stopReason="end_turn"),
        ], connection=number)
        receipt = accepted(owner.dispatch(provider, workspace=str(workspace), key=f"task-{index}"), provider)
        settled(owner, receipt["task_id"])
        expected.append((receipt["task_id"], provider, str(workspace)))
    for service in (first, second):
        page = service.call("tasks")
        assert len(page["tasks"]) == 20 and page["next_cursor"]
        last = service.call("tasks", cursor=page["next_cursor"])
        assert last["next_cursor"] is None
        actual = [(row["task_id"], row["provider"], row["workspace"])
                  for row in page["tasks"] + last["tasks"]]
        assert actual == expected[::-1]


def test_default_info_preserves_the_v024_fields(lab):
    mcp = connect(lab, codex=True)
    info = mcp.call("info")
    source = mcp.call("info", section="source")
    assert UUID(info["connection_id"])
    assert info["server_version"] == mcp.greeting["serverInfo"]["version"]
    assert info["source_sha256"] == source["source_set_sha256"]
    assert info["source_identity_complete"] is True
    assert set(info["providers"]) == {"kimi", "dsh", "codex", "agy", "grok"}
    assert isinstance(info["concurrency"], dict) and isinstance(info["queues"], dict)
    for key, value in {"tool": "wait", "default_seconds": 25, "maximum_seconds": 25,
                       "supports_mixed_tasks": True}.items():
        assert info["wait"][key] == value
    notifications = info["notifications"]
    assert notifications["enabled"] is False and notifications["fallback"] == "wait"
    for host in ("claude_hook", "codex_desktop"):
        assert notifications[host]["configured"] is notifications[host]["enabled"] is False
        assert notifications[host]["ceiling_bytes"] > 0
    assert "Installation only" in info["boundary"]


def test_cold_mcp_starts_a_native_codex_process_only_when_first_used(lab):
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab)])
    mcp = connect(lab, codex=True)

    def loaded_modules():
        source = mcp.call("info", section="source")
        assert not source["untracked_loaded_modules"]
        return {row["module"] for row in source["modules"]}

    def assert_cold():
        assert "chancery.agents.codex_catalog" not in loaded_modules()
        assert not lab.peers.received("codex", method="initialize")

    assert_cold()
    kimi_session = native_session("kimi", "before-codex")
    title = " \t" + "查看" * 160
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=kimi_session),
        prompt(kimi_session, "kimi"),
        update(kimi_session, "tool_call", toolCallId="ordinary", title=title, status="completed"),
        update(kimi_session, "tool_call", toolCallId="credential",
               title="x" * 300 + " token=simulated", status="completed"),
        update(kimi_session, "tool_call", toolCallId="blank", title=" \n ", status="completed"),
        chunk("kimi", kimi_session, "Kimi answer"), native_result("kimi", stopReason="end_turn"),
    ])
    receipt = accepted(mcp.dispatch("kimi"), "kimi")
    task = receipt["task_id"]
    head = settled(mcp, task)
    status = mcp.call("status", task_id=task)
    assert status["turn_id"] == head["turn_id"]
    assert_cold()

    transcript = details(mcp, task, "transcript", turn_id=head["turn_id"])
    recorded = json.dumps(transcript, ensure_ascii=False)
    assert "token=simulated" not in recorded
    assert pages(mcp, "result", task_id=task, turn_id=head["turn_id"])[1] == "Kimi answer"
    assert_cold()

    launch, _ = begin_codex(mcp, lab)
    codex_answer(mcp, launch)
    assert {"chancery.native.codex", "chancery.native.codex.connection", "chancery.native.codex.history"} <= loaded_modules()


def test_default_task_keeps_original_terminal_wake(lab):
    session = native_session("kimi")
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=session), prompt(session, "one"),
        chunk("kimi", session, "Original terminal evidence"), native_result("one", stopReason="end_turn"),
    ])
    mcp = connect(lab, "--claude-hook-wake")
    host_session = str(uuid4())
    pre = {"hook_event_name": "PreToolUse", "session_id": host_session, "tool_use_id": "toolu_default",
           "tool_name": "mcp__agent_chancery__dispatch"}
    flags = ("--state-dir", lab.root, "--service", "agent_chancery")
    assert lab.cli("hook", "identity", *flags, input=pre).returncode == 0
    receipt, payload = _claude_call(mcp, "dispatch", dispatch_args(lab, "kimi", "terminal-only"), "toolu_default")
    head = settled(mcp, receipt["task_id"])
    payload["session_id"] = host_session
    delivered = lab.cli("hook", "watch", *flags, input=payload)
    assert delivered.returncode == 2 and not delivered.stdout, delivered
    frame = json.loads(delivered.stderr)
    _known_event(frame, head, kind="completed")
    read_use = "toolu_default_read"
    read_pre = {**pre, "tool_name": "mcp__agent_chancery__status", "tool_use_id": read_use}
    assert lab.cli("hook", "identity", *flags, input=read_pre).returncode == 0
    original, consumed = _claude_call(mcp, "status", {"task_id": receipt["task_id"]}, read_use)
    assert original["claude_wakeup"]["proofs"]
    consumed["session_id"] = host_session
    done = lab.cli("hook", "consume", *flags, input=consumed)
    assert (done.returncode, done.stdout, done.stderr) == (0, "", "")
    repeated = lab.cli("hook", "watch", *flags, input=payload)
    assert (repeated.returncode, repeated.stdout, repeated.stderr) == (0, "", "")
