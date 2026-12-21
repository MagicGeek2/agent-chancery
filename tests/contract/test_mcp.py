import hashlib
import json
import shutil
import sqlite3
import stat
from contextlib import closing
from pathlib import Path

import pytest

from chancery.state.modeb_schema import APPLICATION_ID, SCHEMA_VERSION

from mcp_cases import (
    accepted, digest, native_session, no_new_native_sessions, pages, peer_done, recorded_turn, refused, settled,
)
from peers.control import startup_steps
from v024_cases import V026_PROVIDERS, connect, plan_acp


TOOL_NAMES = {
    "info", "list_delegates", "dispatch", "tasks", "status", "wait", "respond", "followup",
    "cancel", "close", "result", "artifact",
}
ACP_PROVIDERS = ("kimi", "dsh")
V023_DESCRIPTION_BYTES = {
    "info": 45, "dispatch": 81, "tasks": 18, "status": 15, "wait": 68, "respond": 30,
    "followup": 54, "cancel": 21, "close": 20, "result": 113, "artifact": 43,
}


def provider_names(reply):
    records = reply["providers"]
    return set(records) if isinstance(records, dict) else {row["provider"] for row in records}


def test_stdio_discovery_and_no_skill_delegation(lab):
    mcp = lab.serve()
    greeting = mcp.greeting
    assert greeting["serverInfo"]["name"] == "agent-chancery"
    assert greeting["protocolVersion"]
    assert "tools" in greeting["capabilities"]
    instructions = greeting["instructions"]
    assert instructions.index("dispatch") < instructions.index("notification.read") < instructions.index("result")
    assert "提醒通道受限或确认漏收" in instructions
    assert all(word in instructions for word in ("ready", "full_read_required", "review_required"))
    assert mcp.request("ping", rpc_id=0) == {"jsonrpc": "2.0", "id": 0, "result": {}}
    discovery = mcp.request("tools/list", rpc_id=1)
    tools = {tool["name"]: tool for tool in discovery["result"]["tools"]}
    assert len(discovery["result"]["tools"]) == len(tools)
    assert TOOL_NAMES <= tools.keys()
    wait_description = tools["wait"]["description"]
    assert all(purpose in wait_description for purpose in ("提醒通道受限", "确认漏收", "按已收到的提醒回读"))
    schemas = {name: tool["inputSchema"] for name, tool in tools.items()}
    assert all(schema["type"] == "object" and "oneOf" not in schema for schema in schemas.values())
    dispatch = schemas["dispatch"]
    assert set(dispatch["required"]) == {"provider", "workspace", "instruction", "request_key"}
    advertised = set(dispatch["properties"]["provider"]["enum"])
    assert advertised == set(V026_PROVIDERS) | {"grok", "auto"}
    assert {"constraints", "reasoning_effort"} <= dispatch["properties"].keys()
    assert all("provider" not in schema.get("required", []) for name, schema in schemas.items()
               if name != "dispatch")
    meta = discovery["result"].get("_meta", {})
    if "agent_chancery/instructions" in meta:
        assert meta["agent_chancery/instructions"] == instructions
    no_new_native_sessions(lab)

    for provider in ACP_PROVIDERS:
        session = native_session(provider)
        instruction, turn, answer = recorded_turn(f"{provider}-new", lab.workspace, session)
        lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session) + turn)
        # Correct the argument using the advertised schema, with no skill installed in this HOME.
        refused(mcp.dispatch(provider, key="discovery", instruction=instruction, too_many=True), "invalid_params")
        assert not lab.peers.events(provider)
        receipt = accepted(mcp.dispatch(provider, key="discovery", instruction=instruction), provider)
        end = settled(mcp, receipt["task_id"])
        assert end["operation_id"] == receipt["operation_id"]
        assert end["state"] == "completed"
        page, text = pages(mcp, "result", task_id=receipt["task_id"], limit=7)
        assert text == answer and page["turn_id"] == end["turn_id"]
        peer_done(lab, provider)
        assert len(lab.peers.received(provider, method="session/prompt")) == 1


@pytest.mark.v024("b")
def test_v024_discovery_advertises_current_providers_and_measures_the_complete_wire(lab, record_property):
    mcp = connect(lab, codex=True, ready=False)
    mcp.capture_wire(1, 2)
    greeting = mcp.request("initialize", {
        "protocolVersion": "2024-11-05", "capabilities": {},
        "clientInfo": {"name": "offline-tool-bytes", "version": "1"},
    }, rpc_id=1)
    assert greeting["result"]["protocolVersion"] == "2024-11-05"
    mcp.notify("notifications/initialized", {})
    discovery = mcp.request("tools/list", {}, rpc_id=2)
    listed = discovery["result"]["tools"]
    tools = {tool["name"]: tool for tool in listed}
    assert len(listed) == len(tools) and TOOL_NAMES <= tools.keys()
    for name in ("info", "tasks"):
        providers = tools[name]["inputSchema"]["properties"]["provider"]["enum"]
        assert len(providers) == len(V026_PROVIDERS) + 1 and set(providers) == set(V026_PROVIDERS) | {"grok"}
    dispatch_providers = tools["dispatch"]["inputSchema"]["properties"]["provider"]["enum"]
    assert len(dispatch_providers) == len(V026_PROVIDERS) + 2 and set(dispatch_providers) == set(V026_PROVIDERS) | {"grok", "auto"}

    for rpc in (1, 2):
        raw = mcp.raw_frame(rpc)
        assert raw.endswith(b"\n") and not raw.endswith(b"\r\n")
        record_property(f"stdout_frame_{rpc}_sha256", hashlib.sha256(raw).hexdigest())
    descriptions = {name: len(tool["description"].encode("utf-8")) for name, tool in tools.items()}
    for name, size in descriptions.items():
        record_property(f"description_{name}_bytes", size)
        if name in V023_DESCRIPTION_BYTES:
            record_property(f"description_{name}_delta_bytes", size - V023_DESCRIPTION_BYTES[name])
    service = len(greeting["result"]["instructions"].encode("utf-8"))
    complete = len(mcp.raw_frame(2))
    record_property("tool_description_bytes", sum(descriptions.values()))
    record_property("initialize_instruction_bytes", service)
    record_property("initialize_instruction_delta_bytes", service - 436)
    record_property("tools_list_frame_bytes_with_lf", complete)
    record_property("tools_list_frame_delta_bytes", complete - 4074)
    assert mcp.close() == 0
    assert all(not lab.peers.events(provider) for provider in V026_PROVIDERS)


PARSE_ERROR = {
    "jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Invalid request JSON"},
}


@pytest.mark.parametrize("bad", [b"{not json}\n", b"\xff\n", b"[]\n"], ids=["json", "utf8", "nonobject"])
def test_bad_stdio_line_and_next_request(lab, bad):
    mcp = lab.serve()
    mcp.send(bad)
    assert mcp.receive(None) == PARSE_ERROR
    assert mcp.request("ping")["result"] == {}
    assert mcp.call("tasks")["tasks"] == []
    no_new_native_sessions(lab)


def test_oversized_tail_is_discarded_as_one_frame(lab):
    mcp = lab.serve()
    tail = {
        "jsonrpc": "2.0", "id": "oversize-tail", "method": "tools/call",
        "params": {"name": "dispatch", "arguments": {
            "provider": "kimi", "request_key": "tail", "workspace": str(lab.workspace),
            "instruction": "A line fragment must not start a task.",
        }},
    }
    # Use Unicode so the code-point count is below the byte bound. The suffix looks
    # like a complete JSON request after the receiver's first full buffer.
    prefix = "界".encode() * ((8 * 1024 * 1024) // 3 + 1)
    mcp.send(prefix + json.dumps(tail).encode() + b"\n")
    assert mcp.receive(None) == PARSE_ERROR
    assert mcp.request("ping")["result"] == {}
    assert mcp.call("tasks")["tasks"] == []
    assert mcp.close() == 0
    assert mcp.pending == []
    no_new_native_sessions(lab)


def test_stdio_eof_on_a_partial_line(lab):
    mcp = lab.serve()
    mcp.send(b'{"jsonrpc":"2.0","id":2,"method":"ping"}')
    mcp.send_eof()
    assert mcp.receive(None) == PARSE_ERROR
    assert mcp.close() == 0
    assert mcp.pending == []
    no_new_native_sessions(lab)


def test_stdio_rpc_errors_are_distinct(lab):
    mcp = lab.serve()
    mcp.send(b'{"jsonrpc":"1.0","id":0,"method":"ping"}\n')
    assert mcp.receive()["error"]["code"] == -32600
    assert mcp.request("unregistered-method")["error"]["code"] == -32601
    assert mcp.request("tools/call", [])["error"]["code"] == -32602
    assert mcp.request("ping")["result"] == {}
    no_new_native_sessions(lab)


@pytest.mark.parametrize("old_name", ["kimi_dispatch", "dsh_dispatch", "agent_wait"])
def test_retired_mcp_names_cannot_start_a_task(lab, old_name):
    mcp = lab.serve()
    refused(mcp.call(old_name, workspace=str(lab.workspace), instruction="unused"), "unknown_tool")
    no_new_native_sessions(lab)


def test_validation_order_and_no_send(lab):
    mcp = lab.serve()
    bad_dir = str(lab.workspace / "missing")
    for supplied, expected in [
        ({"unused": True}, "invalid_params"),
        ({"provider": "other"}, "invalid_params"),
        ({"constraints": False}, "unsupported_provider"),
        ({"reasoning_effort": None}, "invalid_params"),
        ({"instruction": " \n\t"}, "invalid_params"),
        ({"request_key": ""}, "invalid_params"),
        ({"context": None}, "invalid_params"),
    ]:
        arguments = {"workspace": bad_dir, **supplied}
        reply = mcp.dispatch(**arguments)
        refused(reply, expected)
        if "reasoning_effort" in supplied:
            assert (reply["field"], reply["reason"]) == ("reasoning_effort", "expected_string")
        assert "workspace_not_found_or_not_directory" not in json.dumps(reply), reply

    reply = mcp.dispatch(workspace=bad_dir)
    refused(reply, "invalid_params")
    assert '"workspace"' in json.dumps(reply)
    assert "workspace_not_found_or_not_directory" in json.dumps(reply)
    for seconds in (True, None, -1, 25.01):
        refused(mcp.call("wait", task_id="unassigned", seconds=seconds), "invalid_params")
    mcp.send(b'{"jsonrpc":"2.0","id":"overflow","method":"tools/call","params":'
             b'{"name":"wait","arguments":{"task_id":"unassigned","seconds":1e309}}}\n')
    refused(mcp.receive_call("overflow"), "invalid_params")
    assert mcp.call("tasks")["tasks"] == []
    no_new_native_sessions(lab)


def test_info_default_and_installation_only_inspect_synthetic_paths(lab):
    user_mcp = lab.home / ".claude.json"
    user_mcp.write_text("synthetic contents that must not be read", encoding="utf-8")
    user_mcp.chmod(0)
    project_skill = lab.workspace / ".agents" / "skills" / "agent-chancery" / "SKILL.md"
    project_skill.parent.mkdir(parents=True)
    project_skill.touch()
    mcp = lab.serve()
    ready = mcp.call("info")
    assert set(ACP_PROVIDERS) <= provider_names(ready)
    for provider in ACP_PROVIDERS:
        assert provider_names(mcp.call("info", provider=provider)) == {provider}
    assert {"connection_id", "server_version", "source_sha256", "source_identity_complete",
            "wait", "notifications"} <= ready.keys()

    installation = mcp.call("info", section="installation")
    assert set(ACP_PROVIDERS) <= provider_names(installation)
    clients = installation["client_installation"]
    assert not clients["configuration_contents_read"] and not clients["writes_performed"]
    facts = {}
    for group in clients["clients"].values():
        for row in group:
            path = row["path"]
            resolved = lab.home / path[2:] if path.startswith("~/") else lab.workspace / path
            facts[resolved] = row["exists"]
    assert facts[user_mcp] is True
    assert facts[project_skill] is True
    assert facts[lab.workspace / ".mcp.json"] is False
    no_new_native_sessions(lab)


@pytest.mark.v024("b")
def test_v024_readiness_and_installation_select_each_native_provider(lab, enable_agy):
    agy = Path(__file__).resolve().parents[1] / "peers" / "agy"
    mcp = connect(lab, "--agy-binary", agy, codex=True)
    for section in ({}, {"section": "installation"}):
        report = mcp.call("info", **section)
        assert provider_names(report) == set(V026_PROVIDERS) | {"grok"}
        assert report["providers"]["agy"]["installed"] is True
        for provider in V026_PROVIDERS:
            assert provider_names(mcp.call("info", provider=provider, **section)) == {provider}
    assert mcp.close() == 0
    assert all(not lab.peers.events(provider) for provider in V026_PROVIDERS)


def test_info_source_snapshot_survives_disk_replacement(lab):
    repo = Path(__file__).resolve().parents[2]
    overlay = lab.directory / "overlay"
    shutil.copytree(repo / "src" / "chancery", overlay / "chancery",
                    ignore=shutil.ignore_patterns("__pycache__"))
    mcp = lab.serve(env={"PYTHONPATH": str(overlay)})
    report = mcp.call("info", section="source")
    assert report["algorithm"] == "sha256"
    assert isinstance(report["untracked_loaded_modules"], list)
    rows = report["modules"]
    assert rows
    assert [item["module"] for item in rows] == sorted(item["module"] for item in rows)
    assert report["source_set_sha256"] == digest(json.dumps(rows, sort_keys=True, ensure_ascii=False,
                                                            separators=(",", ":")))
    source = next(item for item in rows if item["module"] == "chancery.cli")
    path = overlay / "chancery" / "cli.py"
    original = path.read_bytes()
    assert source["sha256"] == hashlib.sha256(original).hexdigest()
    assert source["capture_kind"] in {"loaded_source_bytes", "startup_source_snapshot"}
    path.write_bytes(original + b"\n# On-disk text changed after initialize.\n")
    changed = mcp.call("info", section="source")
    assert next(row for row in changed["modules"] if row["module"] == "chancery.cli") == source
    no_new_native_sessions(lab)


def test_cli_serve_requires_an_explicit_state_root(lab):
    failure = lab.cli("serve", input="")
    assert failure.returncode != 0 and "--state-dir" in failure.stderr
    assert not lab.root.exists()
    mcp = lab.serve()
    assert mcp.request("ping")["result"] == {}
    no_new_native_sessions(lab)


def test_serve_checks_private_root_and_current_sqlite_identity(lab):
    good = lab.serve()
    assert good.request("ping")["result"] == {}
    assert good.close() == 0
    store = lab.root / "store"
    database = store / "state.sqlite3"
    assert stat.S_IMODE(lab.root.stat().st_mode) & 0o077 == 0
    assert stat.S_IMODE(database.stat().st_mode) & 0o077 == 0
    seed_bytes = database.read_bytes()

    lab.root.chmod(0o755)
    try:
        insecure = lab.cli("serve", "--state-dir", lab.root, input="")
        assert insecure.returncode != 0 and insecure.stderr
        assert database.read_bytes() == seed_bytes
    finally:
        lab.root.chmod(0o700)

    with closing(sqlite3.connect(database)) as db, db:
        assert db.execute("PRAGMA application_id").fetchone() == (APPLICATION_ID,)
        assert db.execute("PRAGMA user_version").fetchone() == (SCHEMA_VERSION,)
        db.execute("PRAGMA user_version=999")
    legacy = lab.cli("serve", "--state-dir", lab.root, input="")
    assert legacy.returncode != 0 and legacy.stderr
    with closing(sqlite3.connect(database)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (999,)
    no_new_native_sessions(lab)


@pytest.mark.parametrize(("client_name", "expected"), [
    ("codex-mcp-client", {"codex": "same_family", "claude": "caller_only"}),
    ("claude-code", {"claude": "caller_only"}),
])
def test_list_delegates_current_connection_wire_and_compatibility(lab, client_name, expected):
    mcp = lab.serve("--codex-binary", Path(__file__).parents[1] / "peers/codex", client_name=client_name)
    mcp.capture_wire("selected")
    [tool] = [item for item in mcp.request("tools/list")["result"]["tools"] if item["name"] == "list_delegates"]
    assert tool["annotations"] == {"readOnlyHint": True, "openWorldHint": False}
    assert "独立复核" in tool["description"]
    props = tool["inputSchema"]["properties"]
    assert set(props) == {
        "requested_name", "task_tier", "purpose", "cross_vendor",
        "allow_same_vendor_fallback", "estimated_context_tokens", "conditions",
        "reviewed_task_id", "author_model_origin", "caller_model_origin", "caller_model",
    } and props["requested_name"]["maxLength"] == 80
    assert props["caller_model"]["type"] == "string" and props["caller_model"]["maxLength"] == 128
    assert "required" not in tool["inputSchema"]

    frame = mcp.request("tools/call", {"name": "list_delegates", "arguments": {"requested_name": "Kimi Code"}},
                        rpc_id="selected")
    assert mcp.raw_frame("selected").endswith(b"\n")
    [content] = frame["result"]["content"]
    assert content["type"] == "text" and frame["result"]["isError"] is False
    body = json.loads(content["text"])
    assert list(body)[:4] == ["scope", "requested", "rows", "excluded"]
    assert body["requested"] == {
        "name": "Kimi Code", "provider": "kimi", "status": "available", "reason": "default_dispatch",
    }
    assert {row["provider"]: row["reason"] for row in body["excluded"]} == expected | {"grok": "program_missing"}
    assert {row["provider"] for row in body["rows"]} == set(V026_PROVIDERS) - expected.keys()
    assert all(row["basis"] == "default_dispatch" for row in body["rows"])
    assert all(row["work_scope"] is None and row["deliverable"] is None for row in body["rows"])
    old = mcp.call("info", section="agents")
    assert next(iter(old)) == "delegates"
    assert old["delegates"].pop("read") == {"tool": "list_delegates", "arguments": {}}
    current = mcp.call("list_delegates")
    assert current == {key: value for key, value in body.items() if key != "requested"}
    alert = current.pop("lead_quota_alert")
    assert alert["provider"] == ("codex" if client_name == "codex-mcp-client" else "claude")
    assert (alert["level"], alert["coverage"]) == ("unknown", "unobserved")
    assert old["delegates"] == current
    unknown = mcp.call("list_delegates", requested_name="Unlisted Reviewer")
    assert unknown["requested"] == {"name": "Unlisted Reviewer", "status": "unavailable", "reason": "unknown_delegate"}
    refused(mcp.call("list_delegates", requested_name="x" * 81), "invalid_params")
    refused(mcp.call("list_delegates", instruction="business text"), "invalid_params")
    assert not mcp.call("tasks")["tasks"]
    assert all(not lab.peers.events(name) for name in V026_PROVIDERS)


@pytest.mark.parametrize("fault", ["read", "projection"])
def test_failed_alternatives_read_keeps_the_original_dispatch_refusal(lab, fault):
    from tests.contract.test_hosts import _child_patch

    env = _child_patch(lab, f"""
from chancery.api.info import Info

original = Info.selection
def fail_after_greeting(self, caller, **kwargs):
    if not getattr(self, "candidate_read_started", False):
        self.candidate_read_started = True
        return original(self, caller, **kwargs)
    if {fault!r} == "read":
        raise OSError("offline candidate read failure")
    result = original(self, caller, **kwargs)
    result["candidate_checks"] = None
    return result
Info.selection = fail_after_greeting
""")
    mcp = lab.serve(env=env, client_name="kimi-code")
    refusal = mcp.dispatch("kimi")
    refused(refusal, "same_provider_delegation")
    assert refusal["unavailable_reason"] == "same_family"
    assert refusal["candidate_scope"] == "default_dispatch" and refusal["candidate_lookup"] == "unavailable"
    assert "candidates" not in refusal and not mcp.call("tasks")["tasks"]
    no_new_native_sessions(lab)


@pytest.mark.parametrize("provider", [["kimi"], {"name": "kimi"}], ids=["array", "object"])
def test_invalid_container_provider_preserves_rpc_refusal_and_control_lane(lab, provider):
    mcp = lab.serve()
    args = {"provider": provider, "workspace": str(lab.workspace),
            "instruction": "offline prompt", "request_key": "invalid-provider"}
    reply = mcp.request("tools/call", {"name": "dispatch", "arguments": args},
                        rpc_id="invalid-provider-rpc", timeout=3)
    assert reply["id"] == "invalid-provider-rpc" and reply["result"]["isError"] is True
    [item] = reply["result"]["content"]
    error = json.loads(item["text"])
    assert (error["code"], error["field"], error["reason"]) == ("invalid_params", "provider", "invalid_choice")
    assert error["accepted"] is False and error["prompt_write"] == "not_started"
    assert error["this_call_may_have_sent"] is False and error["candidate_lookup"] == "read"
    assert error["unavailable_reason"] == "unknown_provider"
    assert not mcp.call("tasks")["tasks"]
    no_new_native_sessions(lab)

    plan_acp(lab, "kimi", "offline prompt")
    receipt = accepted(mcp.dispatch("kimi", instruction="offline prompt", key="valid-provider"), "kimi")
    assert settled(mcp, receipt["task_id"])["operation_id"] == receipt["operation_id"]
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert mcp.close() == 0


def test_grok_policy_and_history_without_executable(lab):
    mcp = lab.serve()
    assert mcp.call("list_delegates", requested_name="Grok Build")["requested"]["status"] == "unavailable"
    for arguments in ({}, {"section": "installation"}):
        assert not mcp.call("info", provider="grok", **arguments)["providers"]["grok"]["available"]
    policy = mcp.call("info", section="policy", provider="grok")
    assert policy["permissions"]["grok"]["effective"]["default"] == "workspace-write"
    agents = mcp.call("info", section="agents", provider="grok", refresh=True)
    assert agents["route_facts"]["grok"]["program_reason"] == "program_missing"
    quota = mcp.call("info", section="quota", provider="grok", refresh=True)
    assert "grok" in quota["quotas"]
    refused = mcp.dispatch(provider="grok", permissions={"mode": "ask"})
    assert refused["code"] == "provider_unavailable" and not refused["this_call_may_have_sent"]
    page = mcp.call("tasks", provider="grok")
    assert page.get("tasks") == [], page
    assert mcp.request("ping")["result"] == {}
    no_new_native_sessions(lab)
