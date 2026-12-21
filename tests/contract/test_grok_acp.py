"""Grok Build through installed MCP stdio and a scripted native child."""

import json
from pathlib import Path

import pytest

from fixtures.hosts.interaction_wire import callback, original_options, selected, waiting
from mcp_cases import (
    accepted, action_attempts, chunk, details, eventually, native_recv, native_result, prompt,
    released_owner, retired, settled,
)
from peers.control import BINARIES
from tests.contract.test_hosts import _child_patch
from tests.fixtures.modeb_policy import publish_fixture_policy


SESSION = "acp-123"
MODEL = "grok-4.6"
OTHER = "future-id"
USAGE = {"inputTokens": 300000, "cachedReadTokens": 100000, "cacheCreationTokens": 0,
         "reasoningTokens": 4, "outputTokens": 100, "totalTokens": 300100, "modelCalls": 3}


@pytest.fixture
def grok(lab, monkeypatch):
    return _serve_grok(lab, monkeypatch)


def _serve_grok(lab, monkeypatch, *, env=None):
    peer = Path(__file__).resolve().parents[1] / "peers" / "fake-grok"
    monkeypatch.setitem(BINARIES, "grok", peer)
    home = lab.directory / "custom-home"
    home.mkdir()
    lab.env["GROK_CONFIG_PATH"] = "not-used"
    publish_fixture_policy(lab.root, b'schema=1\n[permissions.grok]\nallowed=["workspace-write","ask"]\n'
                           b'[delegation]\ndeny=[{provider="grok",model="denied-id"}]\n')
    return lab.serve("--grok-binary", peer, "--grok-home", home, env=env), home / "deleted"


def options(model):
    return {"configOptions": [
        {"id": "model", "currentValue": model, "options": [{"value": MODEL, "name": "CIST"}]},
        {"id": "reasoning_effort", "currentValue": "medium", "options": [{"value": "medium"}]},
    ]}


def attach(resume=False):
    return [
        native_recv("initialize", {"protocolVersion": 1}, capture_id="init"),
        native_result("init", protocolVersion=1, agentCapabilities={"sessionCapabilities": {"resume": {}, "close": {}}}),
        native_recv("session/resume" if resume else "session/new", {"sessionId": SESSION} if resume else {},
                    capture_id="open"),
        native_result("open", sessionId=SESSION, models={"_meta": {"acceptsUnlistedModelIds": True}}, **options(MODEL)),
    ]


def configure(model):
    steps = []
    for key, value in (("model", model), ("reasoning_effort", "medium")):
        steps.extend([native_recv("session/set_config_option", {"configId": key, "value": value}, capture_id=key),
                      native_result(key, **options(model))])
    return steps


def close_steps():
    return [native_recv("session/close", {"sessionId": SESSION}, capture_id="close"),
            native_result("close", _meta={"x.ai/closeOutcome": "closed"})]


def test_refresh_and_policy_passthrough(lab, grok):
    mcp, deleted = grok
    lab.peers.plan("grok", [*attach(), *close_steps()])
    report = mcp.call("info", section="agents", provider="grok", refresh=True)
    assert report["catalogs"]["grok"]["observation"]["accepts_unlisted_models"], report
    assert deleted.read_text().splitlines() == [SESSION]
    assert mcp.dispatch("grok", model="denied-id", key="deny")["code"] == "delegation_denied"
    assert mcp.dispatch("grok", model="CIST", key="name")["code"] == "model_combination_unavailable"
    lab.peers.plan("grok", [*attach(), *configure(OTHER), prompt(SESSION, "turn"), chunk("grok", SESSION, "OK"),
                            native_result("turn", stopReason="end_turn")], connection=2)
    task = accepted(mcp.dispatch("grok", model=OTHER), "grok")["task_id"]
    settled(mcp, task)


def test_ask_usage_resume_and_close(lab, grok):
    mcp, deleted = grok
    lab.peers.plan("grok", [
        *attach(), *configure(MODEL), prompt(SESSION, "turn"),
        callback("approval", "session/request_permission", SESSION, options=original_options(), toolCall={
            "toolCallId": "test", "title": "Bash", "kind": "execute",
            "rawInput": {"command": "echo test", "cwd": str(lab.workspace)}}),
        selected("approval", "approve_once"), chunk("grok", SESSION, "done"),
        {"send": {"method": "_x.ai/session_notification", "params": {
            "sessionId": SESSION, "type": "response_completed", "usage": dict.fromkeys(USAGE, 0)}}},
        native_result("turn", stopReason="end_turn", _meta={"usage": USAGE, "modelId": MODEL}),
    ])
    task = accepted(mcp.dispatch("grok", model=MODEL, permissions={"mode": "ask"}), "grok")["task_id"]
    _, request = waiting(mcp, task, "permission")
    receipt = mcp.call("respond", task_id=task, request_id=request["request_id"], option_id="approve_once",
                       source_snapshot_sha256=request["source_snapshot_sha256"],
                       review_sha256=request["permission_review"]["review_sha256"])
    assert receipt["write_status"] == "written", receipt
    settled(mcp, task)
    retired(lab, mcp, task)
    report = lab.cli("usage", "report", "--state-dir", lab.root, "--task-id", task)
    assert report.returncode == 0, report.stderr
    [unit] = json.loads(report.stdout)["records"]
    assert unit["turn_configuration"]["effective"]["permission_mode"]["value"] == "ask"
    assert unit["model"] == MODEL and unit["source_kind"] == "grok-acp"
    assert unit["token_components"]["uncached_input_tokens"] == 200000
    assert unit["token_components"]["cache_read_tokens"] == 100000
    assert float(unit["pricing"]["cost_usd"]) == 0.4506, unit
    lab.peers.plan("grok", [*attach(resume=True), *close_steps()], connection=2)
    closed = mcp.call("close", task_id=task)
    assert closed["native_session_closed"], closed
    assert mcp.call("close", task_id=task)["replayed"]
    assert deleted.read_text().splitlines() == [SESSION]


def test_cli_probe_cleanup_and_program_readback(lab, grok):
    _, deleted = grok
    lab.peers.plan("grok", [*attach(), *close_steps()])
    flags = ("--state-dir", lab.root, "--grok-binary", BINARIES["grok"], "--grok-home", deleted.parent)
    probe = lab.cli("agents", "probe", *flags, "--cc-switch", "no",
                    "--kimi-binary", lab.directory / "missing-kimi")
    assert probe.returncode == 0, probe.stderr
    entry, = [item for item in json.loads(probe.stdout)["entries"] if item["family"] == "grok"]
    assert entry["auth"]["status"] == "authenticated"
    assert deleted.read_text().splitlines() == [SESSION]
    report = lab.cli("control", *flags, "--json")
    assert report.returncode == 0, report.stderr
    assert json.loads(report.stdout)["programs"]["grok"]["version"] == "grok 2.0.21 [unified]"
    assert not lab.peers.received("grok", method="session/prompt")


def test_live_close_before_prompt(lab, grok):
    mcp, deleted = grok
    start = attach()
    lab.peers.plan("grok", [*start[:-1], {"gate": "before-open"}, start[-1], *close_steps()])
    task = accepted(mcp.dispatch("grok", model=MODEL), "grok")["task_id"]
    lab.peers.wait_gate("grok", "before-open")
    assert mcp.call("close", task_id=task)["session_close_requested"]
    lab.peers.release("grok", "before-open")
    eventually(lambda: mcp.call("status", task_id=task), lambda head: head["native_session_closed"])
    assert not lab.peers.received("grok", method="session/prompt")
    assert deleted.read_text().splitlines() == [SESSION]


@pytest.mark.parametrize("outcome", ["closed", "unknown", "rpc-error"])
def test_followup_and_disk_cleanup_need_separate_close_evidence(lab, grok, outcome):
    mcp, deleted = grok
    turns = []
    for i in (1, 2):
        lab.peers.plan("grok", [*attach(resume=i == 2), *configure(OTHER), prompt(SESSION, "turn"),
                                chunk("grok", SESSION, "answer"),
                                native_result("turn", stopReason="end_turn", _meta={"usage": USAGE, "modelId": OTHER})],
                       connection=i)
        if i == 1:
            first = accepted(mcp.dispatch("grok", model=OTHER), "grok")
            task = first["task_id"]
        else:
            accepted(mcp.call("followup", task_id=task, instruction="continue", request_key="second"), "grok")
        turns.append(settled(mcp, task))
        retired(lab, mcp, task, epoch=i)
    if outcome == "closed":
        bindings = {row["turn_id"]: row for row in details(mcp, task, "turns")}
        for turn in turns:
            scope = {"turn_id": turn["turn_id"], "limit": 16000}
            config = details(mcp, task, "configuration", **scope)
            permission = config["effective"]["permission_mode"]
            assert permission["value"] == "workspace-write"
            assert permission["native_ref"] == {"operation_id": turn["operation_id"],
                                                "connection_id": bindings[turn["turn_id"]]["connection_id"]}
            summary = details(mcp, task, "configuration", view="summary", **scope)
            assert summary["effective"]["fields"]["permission_mode"]["value"] == permission["value"]
            usage = details(mcp, task, "usage", **scope)
            assert usage["turn_configuration"]["effective"]["permission_mode"] == permission
    if outcome == "rpc-error":
        (deleted.parent / "fail-delete").touch()
        response = rpc_error("close", -32603, "close failed")
    else:
        response = native_result("close", _meta={"x.ai/closeOutcome": outcome})
    lab.peers.plan("grok", [*attach(resume=True), close_steps()[0], response], connection=3)
    closed = mcp.call("close", task_id=task)
    assert closed["native_session_closed"] is (outcome == "closed"), closed
    replay = mcp.call("close", task_id=task)
    assert replay["native_close"] == closed["native_close"]
    [action] = [item for item in details(mcp, task, "actions") if item["kind"] == "close"]
    native = action["native_receipt"]
    cleanup = "unconfirmed" if outcome == "rpc-error" else "deleted"
    assert native["session_cleanup"] == closed["session_cleanup"] == replay["session_cleanup"] == cleanup
    if outcome == "unknown":
        assert native["basis"] == "native_close_unconfirmed"
    if outcome == "rpc-error":
        assert native["basis"] == "native_rpc_error" and native["raw_error"]["code"] == -32603
    assert deleted.read_text().splitlines() == [SESSION]


def rpc_error(label, code, message):
    return {"send": {"error": {"code": code, "message": message}}, "reply_to": label}


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("failure", ["invalid", "mismatch", "cancel"])
def test_startup_failure_discards_only_new_session(lab, grok, resume, failure):
    mcp, deleted = grok
    connection = 1 + int(resume)
    if resume:
        lab.peers.plan("grok", [*attach(), *configure(OTHER), prompt(SESSION, "first"),
                                chunk("grok", SESSION, "answer"), native_result("first", stopReason="end_turn")])
        task = accepted(mcp.dispatch("grok", model=OTHER), "grok")["task_id"]
        settled(mcp, task)
        retired(lab, mcp, task)
    steps = attach(resume=resume)
    if failure == "cancel":
        steps.insert(-1, {"gate": "opening"})
    else:
        steps.extend([configure(OTHER)[0], rpc_error("model", -32602, "Invalid params") if failure == "invalid"
                      else native_result("model", **options(MODEL))])
    lab.peers.plan("grok", steps, connection=connection)
    if resume:
        accepted(mcp.call("followup", task_id=task, instruction="continue", request_key="second"), "grok")
    else:
        task = accepted(mcp.dispatch("grok", model=OTHER), "grok")["task_id"]
    if failure == "cancel":
        lab.peers.wait_gate("grok", "opening", connection=connection)
        assert mcp.call("cancel", task_id=task)["acceptance"] == "prompt_not_sent"
        lab.peers.release("grok", "opening", connection=connection)
    eventually(lambda: released_owner(lab, task, connection), bool)
    assert len(lab.peers.received("grok", method="session/prompt")) == int(resume)
    assert (deleted.read_text().splitlines() if deleted.exists() else []) == ([] if resume else [SESSION])


def test_failed_refresh_preserves_last_good_catalog(lab, grok):
    mcp, _ = grok
    lab.peers.plan("grok", [*attach(), *close_steps()])
    first = mcp.call("info", section="agents", provider="grok", refresh=True)["catalogs"]["grok"]
    lab.peers.plan("grok", [*attach()[:-1], rpc_error("open", -32603, "failed")], connection=2)
    last = mcp.call("info", section="agents", provider="grok", refresh=True)["catalogs"]["grok"]
    assert last["observed_at"] == first["observed_at"] and last["stale"]
    assert last["last_refresh_error"]["reason"] == "acp_session_rejected"
    assert [row["model"] for row in last["combinations"]] == [MODEL]


def test_cleanup_failure_does_not_publish_observed_menu(lab, grok):
    mcp, deleted = grok
    (deleted.parent / "fail-delete").touch()
    lab.peers.plan("grok", [*attach(), *close_steps()])
    menu = mcp.call("info", section="agents", provider="grok", refresh=True)["catalogs"]["grok"]
    assert menu["status"] == "unverified" and menu["reason"] == "session_cleanup_unconfirmed"
    assert not menu.get("combinations")


def test_auth_blocks_dispatch_until_explicit_refresh(lab, grok):
    mcp, deleted = grok
    lab.peers.plan("grok", [*attach()[:-1], rpc_error("open", -32000, "Authentication required")])
    report = mcp.call("info", section="agents", provider="grok", refresh=True)
    assert report["catalogs"]["grok"]["auth"] == "auth_required"
    assert report["entries"][0]["auth"]["status"] == "auth_required", report["entries"]
    rejected = mcp.dispatch("grok", model=MODEL)
    assert rejected["code"] == "provider_unavailable" and rejected["reason"] == "auth_required", rejected
    assert not deleted.exists()
    lab.peers.plan("grok", [*attach(), *close_steps()], connection=2)
    report = mcp.call("info", section="agents", provider="grok", refresh=True)
    last = report["catalogs"]["grok"]
    assert report["entries"][0]["auth"]["status"] == "authenticated", report["entries"]
    assert last["auth"] == "authenticated" and last["status"] == "observed"
    assert deleted.read_text().splitlines() == [SESSION]


def test_inconsistent_aggregate_total_is_not_settled(lab, grok):
    mcp, _ = grok
    usage = {**USAGE, "totalTokens": 1}
    lab.peers.plan("grok", [*attach(), *configure(MODEL), prompt(SESSION, "turn"),
                            chunk("grok", SESSION, "answer"),
                            native_result("turn", stopReason="end_turn", _meta={"usage": usage, "modelId": MODEL})])
    task = accepted(mcp.dispatch("grok", model=MODEL), "grok")["task_id"]
    end = settled(mcp, task)
    retired(lab, mcp, task)
    result = details(mcp, task, "usage", turn_id=end["turn_id"], limit=16000)
    assert result["state"] == "partial" and result["parts"].get("total_tokens") is None
    report = lab.cli("usage", "report", "--state-dir", lab.root, "--task-id", task)
    assert report.returncode == 0, report.stderr
    [unit] = json.loads(report.stdout)["records"]
    assert unit["state"] == "partial" and unit["total_tokens"] is unit["reported_settled_tokens"] is None
    assert "invalid_native_counters" in unit["pricing"]["unknown_limits"]


def test_zero_prompt_tokens_do_not_settle_usage(lab, grok):
    mcp, _ = grok
    usage = {**dict.fromkeys(USAGE, 0), "modelCalls": 1}
    lab.peers.plan("grok", [*attach(), *configure(MODEL), prompt(SESSION, "turn"),
                            chunk("grok", SESSION, "answer"),
                            native_result("turn", stopReason="end_turn", _meta={"usage": usage, "modelId": MODEL})])
    task = accepted(mcp.dispatch("grok", model=MODEL), "grok")["task_id"]
    settled(mcp, task)
    retired(lab, mcp, task)
    result = details(mcp, task, "usage")
    assert result["state"] != "settled" and not result.get("units")


def test_armed_prompt_zero_byte_failure_discards_new_session(lab, monkeypatch):
    env = _child_patch(lab, """
from chancery.common import ToolError
from chancery.tasks.modeb_controller import ModeBController

original_guard = ModeBController._first_write_guard
def reject_prompt(self, method):
    if method == "session/prompt":
        raise ToolError("provider_unavailable", "Blocked before first byte")
    return original_guard(self, method)
ModeBController._first_write_guard = reject_prompt
""")
    mcp, deleted = _serve_grok(lab, monkeypatch, env=env)
    lab.peers.plan("grok", [*attach(), *configure(MODEL)])
    task = accepted(mcp.dispatch("grok", model=MODEL), "grok")["task_id"]
    retired(lab, mcp, task)
    [action] = [row for row in details(mcp, task, "actions") if row["kind"] == "prompt"]
    [attempt] = action_attempts(lab, action["action_id"])
    assert action["phase"] == "not_sent" and attempt["basis"] == "provider_unavailable"
    assert attempt["bytes_written"] == 0 and attempt["zero_effect"]
    assert mcp.call("status", task_id=task)["write_status"] == "not_written"
    assert not lab.peers.received("grok", method="session/prompt")
    assert deleted.read_text().splitlines() == [SESSION]


def test_inflight_close_timeout_retires_writer_without_confirming(lab, monkeypatch):
    env = _child_patch(lab, """
from chancery.native.modeb import ACPConnection

original_rpc = ACPConnection.rpc
def with_timeout(self, method, *args, **kwargs):
    if method == "session/close":
        self.deadline = .25
    return original_rpc(self, method, *args, **kwargs)
ACPConnection.rpc = with_timeout
""")
    mcp, deleted = _serve_grok(lab, monkeypatch, env=env)
    # Withhold both replies. The peer stays alive until the controller closes stdin.
    lab.peers.plan("grok", [*attach(), *configure(MODEL), prompt(SESSION, "turn"), close_steps()[0]])
    task = accepted(mcp.dispatch("grok", model=MODEL), "grok")["task_id"]
    eventually(lambda: lab.peers.received("grok", method="session/prompt"), bool)
    close = mcp.call("close", task_id=task)
    assert close["task_closed"] and not close["native_session_closed"]
    assert close["native_close"] == "unconfirmed" and close["session_cleanup"] == "deleted"
    resource = retired(lab, mcp, task)
    cleanup = resource["retirement"]["cleanup"]
    assert cleanup["resources_released"] and cleanup["process_group_exited"]
    [action] = [row for row in details(mcp, task, "actions") if row["kind"] == "close"]
    assert action["native_receipt"]["basis"] == "native_rpc_timeout"
    assert mcp.call("close", task_id=task)["native_close"] == "unconfirmed"
    assert len(lab.peers.received("grok", method="session/close")) == 1
    assert deleted.read_text().splitlines() == [SESSION]
