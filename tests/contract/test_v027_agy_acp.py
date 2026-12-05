"""Cold agy continuations and native usage through the MCP entry point."""

from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path
from threading import Event

import pytest

from chancery.state import State
from chancery.state.policy_file import write_policy
from chancery.usage.collector import Collector
from mcp_cases import accepted, chunk, db_read, details, eventually, native_recv, native_result, pages, prompt, refused, retired, settled


SESSION_FRAME = json.loads(
    (Path(__file__).resolve().parents[1] / "fixtures/native/v026-acp/agy-v027-session.json").read_text()
)
SESSION = SESSION_FRAME["sessionId"]
NEON = "gemini-4-neon"
HYDROGEN = "gemini-4-hydrogen"
MODE = "accept-edits"
USAGE = {"inputTokens": 95, "outputTokens": 25, "cachedReadTokens": 54,
         "cachedWriteTokens": 6, "thoughtTokens": 9, "totalTokens": 120}


@pytest.fixture
def agy_mcp(lab, enable_agy):
    with closing(State(lab.root)):
        write_policy(lab.root, b'schema=1\n[permissions.agy]\nallowed=["native","auto-approve","skip"]\n')
    return lab.serve()


def _settings(model, effort, mode):
    options = deepcopy(SESSION_FRAME["configOptions"])
    for option, value in zip(options, (model, effort, mode), strict=True):
        option["currentValue"] = value
    return {"configOptions": options}


def _update(kind, **fields):
    return {"send": {"method": "session/update", "params": {
        "sessionId": SESSION, "update": {"sessionUpdate": kind, **fields},
    }}}


def _attach(lab, method, *, mode="default"):
    capabilities = deepcopy(SESSION_FRAME["agentCapabilities"])
    if method == "session/load":
        del capabilities["sessionCapabilities"]["resume"]
    params = {"cwd": str(lab.workspace), "mcpServers": []}
    if method != "session/new":
        params["sessionId"] = SESSION
    steps = [
        native_recv("initialize", {"protocolVersion": 1}, capture_id="init"),
        native_result("init", protocolVersion=1, agentCapabilities=capabilities),
        native_recv(method, params, capture_id="attach"),
    ]
    if method == "session/load":
        steps.extend([
            _update("user_message_chunk", content={"type": "text", "text": "original question"}),
            _update("agent_message_chunk", messageId="replay", content={"type": "text", "text": "original answer"}),
        ])
    # Both cold ACP entry points return the provider defaults, even after a
    # different model, effort and permission mode in the previous process.
    return [*steps, native_result("attach", sessionId=SESSION, models=SESSION_FRAME["models"],
                                  **_settings(NEON, "high", mode))]


def _select(config_id, value, **result):
    return [
        native_recv("session/set_config_option",
                    {"sessionId": SESSION, "configId": config_id, "value": value}, capture_id=config_id),
        native_result(config_id, **result),
    ]


def _configure(model, effort, *, cold=False, fault=None, mode=MODE, initial_mode="default"):
    steps = [
        *_select("model", model, **_settings(model, "high", initial_mode)),
        *_select("thought_level", effort, **_settings(model, effort, initial_mode)),
    ]
    if mode is None:
        return steps
    if not cold:
        return [*steps, *_select("mode", mode, **_settings(model, effort, mode))]
    steps += [native_recv("session/set_mode", {"sessionId": SESSION, "modeId": mode}, capture_id="restore-mode")]
    if fault == "empty-mode-ack":
        return [*steps, native_result("restore-mode"), *_select("mode", mode, **_settings(model, effort, mode))]
    if fault == "readback-missing":
        return [*steps, native_result("restore-mode"), *_select("mode", mode)]
    steps.extend([_update("current_mode_update", currentModeId="default" if fault == "mode-mismatch" else mode),
                  native_result("restore-mode")])
    if fault != "mode-mismatch":
        observed_effort = "high" if fault == "effort-drift" else effort
        steps.extend(_select("mode", mode, **_settings(model, observed_effort, mode)))
    return steps


@pytest.mark.parametrize(("method", "explicit", "fault"), [
    ("session/resume", False, None),
    ("session/resume", False, "empty-mode-ack"),
    ("session/load", True, None),
    ("session/resume", False, "readback-missing"),
    ("session/resume", False, "effort-drift"),
    ("session/resume", False, "mode-mismatch"),
])
def test_agy_cold_configuration_is_restored_before_prompt(lab, agy_mcp, method, explicit, fault):
    lab.peers.plan("agy", [
        *_attach(lab, "session/new"), *_configure(HYDROGEN, "low"), prompt(SESSION, "first-turn"),
        chunk("agy", SESSION, "first answer"), native_result("first-turn", stopReason="end_turn", usage=USAGE),
    ])
    model, effort = (NEON, "high") if explicit else (HYDROGEN, "low")
    second = [*_attach(lab, method), *_configure(model, effort, cold=True, fault=fault)]
    refuse = fault not in {None, "empty-mode-ack"}
    if not refuse:
        second += [prompt(SESSION, "second-turn")]
        if method == "session/load":
            second.append(_update("agent_message_chunk", messageId="replay",
                                  content={"type": "text", "text": "trailing historical fragment"}))
        second += [chunk("agy", SESSION, "fresh answer"), native_result("second-turn", stopReason="end_turn", usage=USAGE)]
    lab.peers.plan("agy", second, connection=2)
    mcp = agy_mcp
    first = accepted(mcp.dispatch("agy", model=HYDROGEN, reasoning_effort="low",
                                  permissions={"mode": "auto-approve"}), "agy")
    task = first["task_id"]
    original = settled(mcp, task)
    retired(lab, mcp, task)

    override = {"model": model, "reasoning_effort": effort} if explicit else {}
    receipt = accepted(mcp.call("followup", task_id=task, request_key="continue", instruction="Continue", **override), "agy")
    if refuse:
        stopped = eventually(lambda: mcp.call("status", task_id=task), lambda row: (
            row.get("operation_id") == receipt["operation_id"] and row.get("write_status") == "not_written"
        ))
        assert stopped["turn_id"] is None
        assert not lab.peers.received("agy", connection=2, method="session/prompt")
        retired(lab, mcp, task, epoch=2)
        return

    end = settled(mcp, task)
    assert end["operation_id"] == receipt["operation_id"] and end["turn_id"] != original["turn_id"]
    inputs = lab.peers.received("agy", connection=2)
    assert [row["method"] for row in inputs] == [
        "initialize", method, "session/set_config_option", "session/set_config_option", "session/set_mode",
        "session/set_config_option", "session/prompt",
    ]
    assert [(row["params"]["configId"], row["params"]["value"]) for row in inputs[2:4]] == [
        ("model", model), ("thought_level", effort),
    ]
    assert inputs[4]["params"]["modeId"] == MODE
    assert pages(mcp, "result", task_id=task, turn_id=end["turn_id"])[1] == "fresh answer"
    usage = eventually(lambda: details(mcp, task, "usage", turn_id=end["turn_id"], limit=16000),
                       lambda value: value["turns"][0]["total_tokens"] == USAGE["totalTokens"])
    evidence = usage["turns"][0]["turn_configuration"]
    assert evidence["thread_settings"]["model"]["value"] == model
    assert evidence["thread_settings"]["reasoning_effort"]["value"] == effort
    assert evidence["thread_settings"]["permissions.mode"]["value"] == MODE
    for name in ("model", "reasoning_effort"):
        assert evidence["effective"]["fields"][name]["level"] == "unknown"


@pytest.mark.parametrize(("method", "fault"), [
    ("session/resume", None), ("session/load", None), ("session/resume", "readback-missing"),
    ("session/resume", "mode-mismatch"), ("session/resume", "original-unverified"),
])
def test_agy_skip_cold_continuation_restores_only_the_original_working_mode(lab, agy_mcp, method, fault):
    working_mode = "plan"
    lab.peers.plan("agy", [
        *_attach(lab, "session/new", mode=working_mode),
        *_configure(HYDROGEN, "low", mode=None, initial_mode=working_mode),
        prompt(SESSION, "first"), chunk("agy", SESSION, "first answer"),
        native_result("first", stopReason="end_turn", usage=USAGE),
    ])
    first = accepted(agy_mcp.dispatch("agy", model=HYDROGEN, reasoning_effort="low",
                                      permissions={"mode": "skip"}), "agy")
    task = first["task_id"]
    original = settled(agy_mcp, task)
    retired(lab, agy_mcp, task)

    second = _attach(lab, method)
    if fault == "original-unverified":
        # Simulate a retained turn whose original readback is unavailable.
        with closing(State(lab.root)) as state, state.write() as db:
            db.execute("""
                UPDATE turn SET native_binding_json=json_remove(
                    native_binding_json,'$.configuration_head.configuration.config_options'
                ) WHERE turn_id=?
            """, (original["turn_id"],))
    else:
        second.extend(_configure(HYDROGEN, "low", cold=True, fault=fault, mode=working_mode))
    if fault is None:
        second.extend([prompt(SESSION, "second"), chunk("agy", SESSION, "second answer"),
                       native_result("second", stopReason="end_turn", usage=USAGE)])
    lab.peers.plan("agy", second, connection=2)
    receipt = accepted(agy_mcp.call("followup", task_id=task, request_key="resume-skip", instruction="Continue"), "agy")
    if fault is not None:
        end = eventually(lambda: agy_mcp.call("status", task_id=task), lambda row: (
            row.get("operation_id") == receipt["operation_id"] and row.get("write_status") == "not_written"
        ))
        retired(lab, agy_mcp, task, epoch=2)
        assert end["turn_id"] is None
        assert not lab.peers.received("agy", connection=2, method="session/prompt")
        if fault == "original-unverified":
            assert end["diagnostic"]["origin"] == "local_configuration_unavailable"
            assert "working mode is unverified" in end["diagnostic"]["message"]
            assert not lab.peers.received("agy", connection=2, method="session/set_config_option")
    else:
        end = settled(agy_mcp, task)
        assert [row["method"] for row in lab.peers.received("agy", connection=2)] == [
            "initialize", method, "session/set_config_option", "session/set_config_option", "session/set_mode",
            "session/set_config_option", "session/prompt",
        ]
        assert [row["params"]["value"] for row in
                lab.peers.received("agy", connection=2, method="session/set_config_option")] == [
            HYDROGEN, "low", working_mode,
        ]
        assert lab.peers.received("agy", connection=2, method="session/set_mode")[0]["params"]["modeId"] == working_mode
        config = details(agy_mcp, task, "configuration", turn_id=end["turn_id"], limit=16000)
        assert config["requested_permission_mode"] == "skip"
        assert (config["effective_model"], config["effective_reasoning_effort"], config["mode"]) == (
            HYDROGEN, "low", working_mode,
        )
    for connection in (1, 2):
        [start] = [event for event in lab.peers.events("agy", connection=connection) if event["event"] == "start"]
        assert start["argv"] == ["acp", "--stdio", "--dangerously-skip-permissions"]


@pytest.mark.parametrize("structured", (False, True))
def test_agy_quoted_404_does_not_poison_the_original_route(lab, agy_mcp, structured):
    quote = ("⚠️ Agent executor error: HTTP 404\n"
             'Model "gemini-4-hydrogen" is not supported by any configured account. Status: NOT_FOUND')
    if structured:
        tail = [{"send": {"error": {"code": -32603, "message": "Native request rejected",
                                    "data": {"httpStatus": 404, "message": quote}}}, "reply_to": "first"}]
    else:
        tail = [chunk("agy", SESSION, quote), native_result("first", stopReason="end_turn")]
    lab.peers.plan("agy", [
        *_attach(lab, "session/new"), *_configure(HYDROGEN, "low"), prompt(SESSION, "first"), *tail,
    ])
    arguments = {"model": HYDROGEN, "reasoning_effort": "low", "permissions": {"mode": "auto-approve"}}
    first = accepted(agy_mcp.dispatch("agy", **arguments), "agy")
    task = first["task_id"]
    end = eventually(lambda: agy_mcp.call("status", task_id=task), lambda row: row.get("prompt_terminal"))
    assert end["state"] == ("failed" if structured else "needs_review")
    assert end["business_outcome"]["state"] == ("failed" if structured else "unknown")
    reason = "endpoint_unsupported_model" if structured else "endpoint_warning_unverified"
    assert end["business_outcome"]["reason"] == reason
    retired(lab, agy_mcp, task)
    catalog = agy_mcp.call("info", section="agents")["catalogs"]["agy"]
    row = next(row for row in catalog["combinations"] if (row["model"], row["effort"]) == (HYDROGEN, "low"))
    assert row["selectable"] is not structured
    if structured:
        refused(agy_mcp.dispatch("agy", key="retry", **arguments), "model_combination_unavailable")
        assert not lab.peers.events("agy", connection=2)
        return

    new_task_plan = [
        *_attach(lab, "session/new"), *_configure(HYDROGEN, "low"), prompt(SESSION, "second"),
        chunk("agy", SESSION, "second answer"), native_result("second", stopReason="end_turn", usage=USAGE),
    ]
    lab.peers.plan("agy", json.loads(json.dumps(new_task_plan).replace(SESSION, "different-native-session")),
                   connection=2)
    second = accepted(agy_mcp.dispatch("agy", key="retry", **arguments), "agy")
    settled(agy_mcp, second["task_id"])


def test_agy_combination_id_dispatch_accepts_a_noncurrent_model_family(lab, agy_mcp):
    from tests.unit.test_v027_agy_probe import SESSION as PROBE_SESSION, _auth_steps

    lab.peers.plan("agy", _auth_steps({"result": PROBE_SESSION}, closes=True))
    lab.peers.plan("agy", [
        *_attach(lab, "session/new"), *_configure(HYDROGEN, "low"),
        prompt(SESSION, "hydrogen"), chunk("agy", SESSION, "hydrogen answer"),
        native_result("hydrogen", stopReason="end_turn", usage=USAGE),
    ], connection=2)
    catalog = agy_mcp.call("info", section="agents", provider="agy")["catalogs"]["agy"]
    item = next(item for item in catalog["cli_menu"]["items"] if item["combination_id"] == f"{HYDROGEN}-low")
    alias = item["combination_dispatch"]
    assert item["dispatch"] == {"provider": "agy", "model": HYDROGEN, "reasoning_effort": "low"}
    receipt = accepted(agy_mcp.dispatch(**alias, permissions={"mode": "auto-approve"}), "agy")
    end = settled(agy_mcp, receipt["task_id"])
    config = details(agy_mcp, receipt["task_id"], "configuration", turn_id=end["turn_id"], limit=16000)
    assert (config["effective_model"], config["effective_reasoning_effort"]) == (HYDROGEN, "low")


@pytest.mark.parametrize(("stop", "partial"), [("end_turn", True), ("cancelled", True), ("cancelled", False)])
def test_agy_usage_settles_the_original_prompt_once(lab, agy_mcp, stop, partial):
    use = dict(USAGE)
    if partial:
        del use["totalTokens"]
    terminal = native_result("turn", stopReason=stop, usage=use)
    tail = [native_recv("session/cancel", {"sessionId": SESSION})] if stop == "cancelled" else [
        chunk("agy", SESSION, "done"),
    ]
    lab.peers.plan("agy", [
        *_attach(lab, "session/new"), *_configure(HYDROGEN, "low"),
        prompt(SESSION, "turn"), *tail, terminal, terminal,
    ])
    mcp = agy_mcp
    task = accepted(mcp.dispatch("agy", model=HYDROGEN, reasoning_effort="low",
                                 permissions={"mode": "auto-approve"}), "agy")["task_id"]
    if stop == "cancelled":
        lab.peers.wait_for("agy", lambda row: row["event"] == "recv" and row["message"].get("method") == "session/prompt")
        assert mcp.call("cancel", task_id=task)["delivery"]["write_status"] == "written"
    end = settled(mcp, task, stop=stop)
    retired(lab, mcp, task)
    usage = eventually(lambda: details(mcp, task, "usage", turn_id=end["turn_id"], limit=16000),
                       lambda value: value["turns"][0].get("token_components", {}).get("input_tokens") == 95)
    [turn] = usage["turns"]
    assert turn["settlement"] == ("partial" if partial else "settled")
    assert turn["total_tokens"] == ("unknown" if partial else 120)
    assert turn["token_components"]["output_tokens"] == 25
    assert turn["token_components"]["reasoning_output_tokens"] == 9
    assert turn["token_components"]["cache_read_tokens"] == 54
    assert turn["token_components"]["cache_write_tokens"] == 6
    assert turn["token_components"]["uncached_input_tokens"] == "unknown"
    assert bool(turn["unknown_limits"]) == partial
    assert db_read(lab, "SELECT count(*) FROM usage_record WHERE task_id=?", (task,)) == [(1,)]
    assert db_read(lab, "SELECT state FROM v026_settlement WHERE task_id=?", (task,)) == [
        ("partial" if partial else "settled",),
    ]
    if partial and stop == "end_turn":
        # Recreate the old collector's completed scan of this synthetic
        # terminal. Only the accounting projection changed across versions.
        assert mcp.close() == 0
        with closing(State(lab.root)) as state:
            with state.write() as db:
                db.execute("DELETE FROM usage_evidence")
                db.execute("DELETE FROM usage_record")
                row, = db.execute("SELECT operation_id,detail_json FROM usage_scan").fetchall()
                old = json.loads(row["detail_json"])
                del old["prompt_usage_components_checked"]
                db.execute("UPDATE usage_scan SET state='unknown_unsettled',detail_json=? WHERE operation_id=?",
                           (json.dumps(old), row["operation_id"]))
                db.execute("UPDATE v026_settlement SET state='unknown',reason='native_usage_unavailable'")
            collector = Collector(state, Event(), Event())
            collector.scan_once()
            collector.scan_once()
        assert db_read(lab, "SELECT state FROM usage_record WHERE task_id=?", (task,)) == [("partial",)]
        assert db_read(lab, "SELECT state FROM v026_settlement WHERE task_id=?", (task,)) == [("partial",)]
