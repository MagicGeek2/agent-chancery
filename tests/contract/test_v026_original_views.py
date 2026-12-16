"""Public per-turn configuration, transcript and progress agree with original evidence."""

from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path

import pytest

from chancery.hosts import claude
from chancery.hosts.modeb import delivery_rows, item_for
from chancery.hosts.render import notification_frame
from chancery.permissions.source import source_text
from chancery.state.generation import open_state as State
from fixtures.hosts.interaction_wire import prefix, terminal_steps, update
from tests.contract.mcp_cases import (
    accepted, chunk, details, eventually, native_recv, native_result, pages, plan_acp_resume, prompt, ref,
    retired, settled,
)
from tests.contract.test_v026_native_watch import _watch_argv, _watch_env
from tests.contract.v024_cases import connect
from tests.contract.v024_codex_cases import SECOND_TURN, begin_codex, codex_answer, final_turn, opening
from tests.peers.codex_frames import (
    THREAD_ID, TURN_ID, command_steps, frame, history_steps, initialize_steps, resume_steps, settings_updated, turn_steps,
)
from tests.peers.control import startup_steps
from tests.unit.test_v026_codex_execution import read_steps, rollout_file, write_rollout



@pytest.mark.parametrize("provider", ("kimi", "dsh"))
def test_acp_configuration_keeps_original_metadata_after_cold_followup(lab, provider):
    startup, session = prefix(lab, provider)
    lab.peers.plan(provider, [*startup, *terminal_steps(session, "first result")])
    lab.peers.plan(provider, [
        *startup_steps(provider, lab.workspace, session_id=session, resume=True),
        prompt(session, "next", "next"),
        chunk(provider, session, "next result", message="next-message"),
        native_result("next", stopReason="end_turn"),
    ], connection=2)
    mcp = connect(lab)
    launched = accepted(mcp.dispatch(provider), provider)
    task = launched["task_id"]
    original = settled(mcp, task)
    turn_id = original["turn_id"]
    before = details(mcp, task, "configuration", turn_id=turn_id, limit=512)
    assert before["session_id"] == session and before["session_start_method"] == "session/new"
    assert {"agent_info", "capabilities", "config_options"} <= before["native"].keys()

    retired(lab, mcp, task)
    followup = accepted(mcp.call("followup", task_id=task, instruction="next", request_key="next"), provider)
    end = settled(mcp, task)
    assert end["turn_id"] != turn_id and end["operation_id"] == followup["operation_id"]
    next_config = details(mcp, task, "configuration", turn_id=end["turn_id"], limit=512)
    assert next_config["session_start_method"] == {"kimi": "session/load", "dsh": "session/resume"}[provider]
    assert details(mcp, task, "configuration", turn_id=turn_id, limit=512) == before


def test_cold_changed_settings_read_back_by_turn_across_public_surfaces(lab):
    first_model, next_model = ('["deepseek-account","deepseek-flash"]', '["deepseek-account","deepseek-v4-pro"]')
    steps, session = prefix(lab, "dsh")
    lab.peers.plan("dsh", [*steps, *terminal_steps(session, "first result")])
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session, resume=True), prompt(session, "next", "next"),
        chunk("dsh", session, "next result", message="next-message"),
        native_result("next", stopReason="end_turn"),
    ], connection=2)
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session, resume=True),
        prompt(session, "inherited", "inherited"),
        native_result("inherited", stopReason="end_turn"),
    ], connection=3)
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session, resume=True),
        native_recv("session/close", {"sessionId": session}, capture_id="close"), native_result("close"),
    ], connection=4)
    mcp = lab.serve(client_name="kimi-code")
    launched = accepted(mcp.dispatch("dsh", model=first_model, reasoning_effort="high"), "dsh")
    task_id = launched["task_id"]
    original = settled(mcp, task_id)
    retired(lab, mcp, task_id)
    newer = accepted(mcp.call("followup", task_id=task_id, instruction="next", request_key="next",
                              model=next_model, reasoning_effort="low"), "dsh")
    end = settled(mcp, task_id)
    changed_turn = end["turn_id"]
    before = details(mcp, task_id, "configuration", turn_id=changed_turn, limit=512)
    assert before["session_id"] == session and before["session_start_method"] == "session/resume"
    assert before["thread_settings"]["permission_policy"]["value"]
    assert before["native"]["model_execution"] == "not_verified_by_configuration"
    for head, receipt, model, effort in ((original, launched, first_model, "high"), (end, newer, next_model, "low")):
        turn = head["turn_id"]
        view = details(mcp, task_id, "configuration", turn_id=turn)
        configuration = head["configuration"]
        usage = details(mcp, task_id, "usage", turn_id=turn, limit=16000)
        assert view == usage["turn_configuration"]
        assert view == {**configuration, "session_id": session,
                        "session_start_method": "session/new" if head is original else "session/resume"}
        assert view["requested"]["resolved"]["model"] == model
        assert view["requested"]["resolved"]["reasoning_effort"] == effort
        assert view["native"]["model_execution"] == "not_verified_by_configuration"
        for key, choice in (("model", model), ("reasoning_effort", effort)):
            fact = configuration["thread_settings"][key]
            assert view["thread_settings"][key] == fact == configuration["effective"][key]
            assert fact["value"] == choice and fact["native_ref"]["operation_id"] == head["operation_id"]
        report = lab.cli("usage", "report", "--state-dir", lab.root, "--task-id", task_id)
        assert report.returncode == 0, report.stderr
        [pending] = [row for row in json.loads(report.stdout)["pending"] if row["operation_id"] == head["operation_id"]]
        assert pending["turn_configuration"] == view
        watch = lab.cli(*_watch_argv(receipt)[1:], env=_watch_env("kimi", "original-kimi-host"))
        assert watch.returncode == 0, watch.stderr
        notice = json.loads(watch.stdout)
        assert notice["ref"]["turn_id"] == turn
        assert mcp.call("wait", **notice["read"]["arguments"])["turn_configuration"] == configuration

    retired(lab, mcp, task_id, epoch=2)
    inherited = accepted(mcp.call("followup", task_id=task_id, instruction="inherited", request_key="inherited"),
                         "dsh")
    third = settled(mcp, task_id)
    assert third["operation_id"] == inherited["operation_id"]
    third_view = details(mcp, task_id, "configuration", turn_id=third["turn_id"])
    assert tuple(third_view["thread_settings"][key]["value"] for key in ("model", "reasoning_effort")) == (next_model, "low")
    retired(lab, mcp, task_id, epoch=3)
    mcp.call("close", task_id=task_id)
    eventually(lambda: mcp.call("status", task_id=task_id), lambda row: row.get("native_session_closed"))
    assert details(mcp, task_id, "configuration", turn_id=changed_turn, limit=512) == before
    assert details(mcp, task_id, "configuration", turn_id=third["turn_id"]) == third_view


def test_completion_reads_actual_configuration_by_original_turn_and_step(lab):
    startup, session = prefix(lab, "dsh")
    lab.peers.plan("dsh", [*startup, *terminal_steps(session, "first result")])
    plan_acp_resume(lab, "dsh", session, [
        prompt(session, "next", "next"), chunk("dsh", session, "second result"),
        native_result("next", stopReason="end_turn"),
    ])
    fixture = Path(__file__).resolve().parents[1] / "fixtures/native/v026-acp/dsh-model-steps.session.jsonl"
    original_log = [json.loads(line) for line in fixture.read_bytes().splitlines()]
    workspace = str(lab.workspace)
    header = {**original_log[0], "id": session, "cwd": workspace}
    project = "-" + workspace.replace("/", "-") + "--"
    journal = Path(lab.env["DSH_HOME"]) / "sessions" / project / session / "session.v4.jsonl"
    journal.parent.mkdir(parents=True)

    def native_steps(turn, instruction):
        rows = [json.loads(json.dumps(row)) for row in original_log[1:]]
        rows.insert(1, {"type": "user/message", "data": {"turn": turn, "source": {"kind": "user"},
                     "content": [{"type": "text", "text": instruction}]}})
        for row in rows:
            data = row["data"]
            if "turn" in data:
                data["turn"] = turn
            if turn == 2 and row["type"] == "request/header":
                data["header"]["config"].pop("reasoningEffort")
        return rows

    first_native = native_steps(1, "offline prompt")
    second_native = native_steps(2, "next")
    for sequence, row in enumerate((*first_native, *second_native)):
        row["seq"] = sequence

    def publish(rows):
        journal.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")

    publish([header, *first_native])
    mcp = lab.serve(client_name="kimi-code")
    receipt = accepted(mcp.dispatch("dsh"), "dsh")
    task = receipt["task_id"]
    first = settled(mcp, task)

    def execution_view(turn):
        return eventually(lambda: details(mcp, task, "configuration", turn_id=turn),
                          lambda config: len(config.get("effective", {}).get("steps", [])) == 2)

    configuration = execution_view(first["turn_id"])
    session_fields = {key: configuration.pop(key) for key in ("session_id", "session_start_method")}
    assert session_fields == {"session_id": session, "session_start_method": "session/new"}
    retired(lab, mcp, task)
    publish([header, *first_native, *second_native])
    accepted(mcp.call("followup", task_id=task, request_key="next", instruction="next"), "dsh")
    later = settled(mcp, task)
    later_configuration = execution_view(later["turn_id"])
    assert later_configuration["session_start_method"] == "session/resume"
    retired(lab, mcp, task, epoch=2)

    mixed = mcp.call("wait", tasks=[ref(first), ref(later)], seconds=0)
    assert [ref(head) for head in mixed["completed"]] == [ref(first), ref(later)]
    assert mcp.call("wait", task_id=task, seconds=0)["configuration_read"] == mixed["completed"][1]["configuration_read"]

    watch_cli = lab.cli(*_watch_argv(receipt)[1:], env=_watch_env("kimi", "original-kimi-host"))
    assert watch_cli.returncode == 0, watch_cli.stderr
    emitted = json.loads(watch_cli.stdout)
    assert emitted["ref"] == ref(first)
    watch_read = mcp.call("wait", **emitted["read"]["arguments"])
    assert watch_read["turn_configuration"] == configuration
    with closing(State(lab.root)) as state, state.read() as db:
        [row] = delivery_rows(db, notice=watch_read["notification_id"])
        item = item_for(row)
    watch = json.loads(notification_frame(item, ceiling=32768))
    claude_notice = json.loads(claude._frame(item)[0])
    for view in (watch, claude_notice, mixed["completed"][0]):
        assert view["configuration_read"] == first["configuration_read"]
        assert all(term in view["hint"] for term in ("turn_configuration.effective.fields.<字段>",
                   "turn_configuration.effective.steps[]", "同一 step_ref", "level、value、source", "unknown"))
    assert watch["turn_configuration"] == claude_notice["turn_configuration"] == configuration

    cropped = json.loads(notification_frame(
        {**item, "answer_attribution": {"padding": "界" * 500}}, ceiling=1024,
    ))
    assert cropped["details_truncated"] and cropped["ref"] == ref(first)
    assert "turn_configuration" not in cropped and "turn_configuration.effective.fields.<字段>" in cropped["hint"]
    read = {"task_id": cropped["ref"]["task_id"], "turn_id": cropped["ref"]["turn_id"], "section": "configuration"}
    assert read == watch["configuration_read"]["arguments"]
    first_page, text = pages(mcp, "result", limit=128, **read)
    assert ref(first_page) == ref(first) and first_page["eof"] is False
    readback = json.loads(text)
    assert readback.pop("session_id") == session
    assert readback.pop("session_start_method") == "session/new"
    assert readback == configuration
    actual = configuration["effective"]
    assert actual["fields"]["model"]["value"] == "deepseek-flash"
    assert actual["fields"]["model"]["level"] == "native_turn_config"
    assert len(actual["fields"]["model"]["source_sha256"]) == 64
    summary = details(mcp, task, "configuration", turn_id=first["turn_id"], view="summary")
    assert summary["effective"]["fields"]["reasoning_effort"]["level"] == "unknown"
    first_step, second_step = actual["steps"]
    assert first_step["fields"]["reasoning_effort"]["value"] == "high"
    assert second_step["fields"]["reasoning_effort"]["level"] == "unknown"
    for step in actual["steps"]:
        for fact in step["fields"].values():
            assert fact["native_ref"]["step_ref"] == step["step_ref"]
            assert fact["native_ref"]["operation_id"] == first["operation_id"]

    read = mixed["completed"][1]["configuration_read"]
    page, text = pages(mcp, read["tool"], limit=128, **read["arguments"])
    assert ref(page) == ref(later)
    same_turn = json.loads(text)["effective"]["fields"]["reasoning_effort"]
    assert (same_turn["value"], same_turn["level"], same_turn["reason"]) == (None, "unknown", "native_step_settings_differ_or_missing")
    assert same_turn["native_ref"]["operation_id"] == later["operation_id"]


def test_long_codex_cli_ledger_and_cold_configuration_share_exact_original_turns(lab):
    first, second = ("gpt-6.2-sol", "high"), ("gpt-6-luna", "low")
    home = Path(lab.env["CODEX_HOME"])
    path = rollout_file(home)
    write_rollout(path, (TURN_ID, *first), (SECOND_TURN, *second))
    initialize = initialize_steps()
    initialize[1]["send"]["result"]["codexHome"] = str(home)
    initial = opening(lab)
    initial[1]["send"]["result"]["codexHome"] = str(home)
    commands = [step for index in range(24) for step in command_steps(
        lab.workspace, command=f"cat input-{index:02}.txt", item_id=f"read-{index:02}",
    )]
    usage = frame("usage-first")
    counts = dict(inputTokens=441_898, outputTokens=1_600, totalTokens=443_498,
                  cachedInputTokens=417_024, reasoningOutputTokens=80, cacheWriteInputTokens=0)
    usage["params"]["tokenUsage"].update(last=counts, total=counts)
    lab.peers.plan("codex", [
        *initial, *read_steps(lab, *first, path, "before-long"), *turn_steps(),
        *read_steps(lab, *first, path, "long-bound"), *commands,
        *final_turn(lab, hints=({"send": usage},)), {"gate": "retire-first"}, {"exit": 0},
    ])
    lab.peers.plan("codex", [
        *initialize, *resume_steps(lab.workspace),
        *read_steps(lab, *first, path, "before-cold"),
        {"recv": {"method": "thread/settings/update",
                  "params": {"threadId": THREAD_ID, "model": second[0], "effort": second[1]}}, "capture_id": "cold-change"},
        {"send": {"result": {}}, "reply_to": "cold-change"},
        *read_steps(lab, *second, path, "cold-confirmed"),
        settings_updated(lab.workspace, model=second[0], effort=second[1], serviceTier="default"),
        *turn_steps(turn_id=SECOND_TURN, params={"model": second[0], "effort": second[1]}),
        *read_steps(lab, *second, path, "cold-bound"), *final_turn(lab, turn_id=SECOND_TURN),
        {"gate": "retire-second"}, {"exit": 0},
    ], connection=2)
    mcp = connect(lab, codex=True)
    original, _ = begin_codex(mcp, lab, model=first[0], reasoning_effort=first[1])
    first_end = codex_answer(mcp, original)
    task = first_end["task_id"]
    lab.peers.release("codex", "retire-first")
    retired(lab, mcp, task)
    first_config = details(mcp, task, "configuration", turn_id=first_end["turn_id"], limit=512)
    assert first_config["thread_id"] == THREAD_ID
    assert first_config["thread_settings"]["model"]["source"] == "thread/read"
    next_turn = accepted(mcp.call("followup", task_id=task, request_key="next-model", instruction="cold turn",
                                  model=second[0], reasoning_effort=second[1]), "codex")
    next_end = codex_answer(mcp, next_turn, turn_id=SECOND_TURN)
    lab.peers.release("codex", "retire-second", connection=2)
    retired(lab, mcp, task, epoch=2)
    assert details(mcp, task, "configuration", turn_id=first_end["turn_id"], limit=512) == first_config
    cli = lab.cli("usage", "report", "--state-dir", lab.root, "--provider", "codex", "--task-id", task)
    assert cli.returncode == 0, cli.stderr
    report = json.loads(cli.stdout)
    [record] = report["records"]
    assert (record["total_tokens"], record["state"], record["turn_id"]) == (443_498, "settled", first_end["turn_id"])
    assert record["model"] == first[0]
    for head, settings in ((first_end, first), (next_end, second)):
        turn_id = head["turn_id"]
        read = details(mcp, task, "configuration", turn_id=turn_id)
        usage = details(mcp, task, "usage", turn_id=turn_id)
        [row] = [entry for entry in (*report["records"], *report["pending"]) if entry.get("turn_id") == turn_id]
        assert read["thread_id"] == THREAD_ID
        assert read == row["turn_configuration"] == usage["turn_configuration"]
        assert tuple(read["requested"]["resolved"][key] for key in ("model", "reasoning_effort")) == settings
        if head is first_end:
            [unit] = usage["units"]
            observed = [event["message"] for event in lab.peers.events("codex")
                        if event["event"] == "send" and event["message"].get("method") == "thread/tokenUsage/updated"]
            [meter] = observed
            assert "model" not in meter["params"] and unit["model"] == settings[0]
            [update] = unit["basis"]["evidence"]["source_ref"]["updates"]
            assert update["sha256"] == sha256(source_text(meter).encode()).hexdigest()
        for key, field in (("model", settings[0]), ("reasoning_effort", settings[1])):
            assert read["thread_settings"][key]["value"] == read["effective"][key]["value"] == field
            assert read["effective"][key]["native_ref"]["operation_id"] == head["operation_id"]
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert len(lab.peers.received("codex", method="turn/start", connection=2)) == 1


def test_original_transcript_preserves_visible_plan_text_and_tool_order(lab):
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [
        *startup, chunk("kimi", session, "I will look. "),
        update(session, "plan", entries=[{"content": "Read the inputs", "status": "in_progress"}]),
        update(session, "tool_call", toolCallId="read", title="Read input", kind="read", status="completed"),
        update(session, "agent_thought_chunk", content={"type": "text", "text": "hidden fixture"}),
        chunk("kimi", session, "I found it."),
        {"gate": "before-end"}, native_result("first-prompt", stopReason="end_turn"),
    ])
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch("kimi"), "kimi")
    task_id = receipt["task_id"]
    lab.peers.wait_gate("kimi", "before-end")
    head = eventually(lambda: mcp.call("status", task_id=task_id),
                      lambda row: row.get("progress", {}).get("plan"))
    assert head["progress"]["plan"] == [{"step": "Read the inputs", "status": "inProgress"}]
    lab.peers.release("kimi", "before-end")
    assert settled(mcp, task_id)["turn_id"] == head["turn_id"]
    original = details(mcp, task_id, "transcript", turn_id=head["turn_id"], limit=25)
    assert [entry["kind"] for entry in original["entries"]] == ["message", "plan", "tool", "message"]
    assert [entry["excerpt"] for entry in original["entries"] if entry["kind"] == "message"] == [
        "I will look. ", "I found it.",
    ]
    assert "hidden fixture" not in json.dumps(original)


def test_codex_optional_read_extension_is_informational_and_keeps_the_original_answer(lab):
    history = history_steps(lab.workspace)
    history[0]["respond_to"]["send"]["result"]["thread"]["fixtureOptionalField"] = "ignored"
    setup = opening(lab)
    setup[-2]["send"]["result"]["thread"]["fixtureOptionalField"] = "ignored"
    setup[-1]["send"]["params"]["thread"]["fixtureOptionalField"] = "ignored"
    setup[-2:] = reversed(setup[-2:])
    finish = final_turn(lab)
    terminal = finish[-1]["send"]["params"]["turn"]
    terminal["items"] = []
    terminal["itemsView"] = "notLoaded"
    finish = [step for step in finish if step.get("send", {}).get("method") != "item/completed"]
    for step in finish:
        rule = step.get("respond_to", {})
        if rule.get("recv", {}).get("method") == "thread/items/list":
            rule["send"]["result"]["fixtureOptionalField"] = "ignored"
    lab.peers.plan("codex", [*setup, *history, *turn_steps(), *finish])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    head = codex_answer(mcp, receipt, thread_id=THREAD_ID)
    original = details(mcp, receipt["task_id"], "diagnostics", turn_id=head["turn_id"])
    diagnostics = original["wire_diagnostics"]["groups"]
    assert {row["method"] for row in diagnostics if row["code"] == "native_payload_unrecognized"} == {
        "thread/start", "thread/started", "thread/read", "thread/items/list",
    }
    assert all(row["affects_execution"] is False and row["count"] >= 1 for row in diagnostics)
    for row in diagnostics:
        if row["method"] in ("thread/read", "thread/items/list"):
            assert (row["write_status_scope"], row["write_status"]) == ("native_rpc", "written")
        elif row["method"] == "thread/started":
            assert "write_status" not in row
    assert "fixtureOptionalField" not in json.dumps(original)
    assert (head["write_status_scope"], head["write_status"]) == ("business_action", "written")
    page, _ = pages(mcp, "result", task_id=head["task_id"], turn_id=head["turn_id"], section="diagnostics")
    assert ref(page) == ref(head) and page["write_status"] == "written"
    status = mcp.call("status", task_id=receipt["task_id"])
    assert status["write_status"] == "written"
    assert "wire_diagnostics" not in status


def test_codex_failed_settings_read_keeps_its_write_separate_from_the_unsent_prompt(lab):
    lab.peers.plan("codex", [
        *opening(lab),
        {"recv": {"method": "thread/read", "params": {"threadId": THREAD_ID}}, "capture_id": "before-prompt"},
        {"send": {"result": {"thread": {"id": None}}}, "reply_to": "before-prompt"},
    ])
    mcp = connect(lab, family="kimi", codex=True)
    receipt, arguments = begin_codex(mcp, lab)
    task = receipt["task_id"]
    head = eventually(lambda: mcp.call("wait", task_id=task, seconds=0.1),
                      lambda head: head.get("state") == "failed")
    assert head["acceptance"] == "prompt_not_sent"
    assert (head["write_status_scope"], head["write_status"]) == ("business_action", "not_written")
    diagnostic = head["diagnostic"]
    assert (diagnostic["method"], diagnostic["code"]) == ("thread/read", "native_protocol_unsupported")
    assert (diagnostic["write_status_scope"], diagnostic["write_status"]) == ("native_rpc", "written")
    assert not lab.peers.received("codex", method="turn/start")
    assert len(diagnostic["native_record_ref"]["sha256"]) == 64
    original = details(mcp, task, "diagnostics")
    assert original["diagnostic"] == diagnostic
    page, _ = pages(mcp, "result", task_id=task, section="diagnostics")
    assert ref(page) == ref(head) and page["write_status"] == "not_written"
    [turn] = details(mcp, task, "turns")
    assert ref(turn) == ref(head) and turn["native_session_id"] is None

    replay = mcp.call("dispatch", **arguments)
    assert replay["replayed"] and ref(replay) == ref(head)
    audit = eventually(
        lambda: mcp.call("info", section="calls", provider="codex")["records"],
        lambda rows: any(row["tool"] == "dispatch" and row["operation_id"] == head["operation_id"]
                         and row["output"].get("diagnostic") for row in rows),
    )
    output = next(row["output"] for row in audit if row["tool"] == "dispatch"
                  and row["operation_id"] == head["operation_id"] and row["output"].get("diagnostic"))
    assert output["write_status"] == "flushed"
    assert output["operation_delivery"] == {"write_status_scope": "business_action", "write_status": "not_written"}
    assert output["diagnostic"] == diagnostic

    watch_cli = lab.cli(*_watch_argv(receipt)[1:], env=_watch_env("kimi", "original-kimi-host"))
    assert watch_cli.returncode == 0, watch_cli.stderr
    emitted = json.loads(watch_cli.stdout)
    assert ref(emitted["ref"]) == ref(head) and emitted["event"] == "start_failed"
    readback = mcp.call("wait", **emitted["read"]["arguments"])
    with closing(State(lab.root)) as state, state.read() as db:
        [row] = delivery_rows(db, notice=readback["notification_id"])
        item = item_for(row)
    claude_frame, _ = claude._frame(item)
    for rendered in (claude_frame, notification_frame(item, ceiling=32768)):
        notice = json.loads(rendered)
        assert (notice["write_status_scope"], notice["write_status"]) == ("business_action", "not_written")
        [summary] = notice["diagnostics"]
        assert (summary["method"], summary["code"], summary["severity"]) == (
            "thread/read", "native_protocol_unsupported", "error",
        )
        assert (summary["write_status_scope"], summary["write_status"]) == ("native_rpc", "written")


@pytest.mark.parametrize("retry_succeeds", (True, False))
def test_codex_retries_transient_settings_read_on_the_bound_writer(lab, retry_succeeds):
    thread = history_steps(lab.workspace)[0]["respond_to"]["send"]["result"]["thread"]
    home = Path(lab.env["CODEX_HOME"])
    path = rollout_file(home)
    write_rollout(path, (TURN_ID, "launch-model", "low"))
    thread = {**thread, "path": str(path)}
    setup = opening(lab)
    setup[1]["send"]["result"]["codexHome"] = str(home)
    read = {"method": "thread/read", "params": {"threadId": THREAD_ID, "includeTurns": False}}
    temporary = {"error": {"code": -32603, "message": "offline rollout is empty"}}
    retry = {"result": {"thread": {**thread, "model": "offline-after-start", "reasoningEffort": "high"}}}
    needs = [{"recv": read, "capture_id": "retry-settings"},
             {"send": retry if retry_succeeds else temporary, "reply_to": "retry-settings"}]
    if not retry_succeeds:
        needs.extend((
            {"recv": read, "capture_id": "last-settings"},
            {"send": {"error": {"code": -32601, "message": "unavailable"}}, "reply_to": "last-settings"},
        ))
    start = turn_steps()
    lab.peers.plan("codex", [
        *setup,
        {"recv": read, "capture_id": "settings-before"},
        {"send": {"result": {"thread": thread}}, "reply_to": "settings-before"},
        *start[:2],
        {"recv": read, "capture_id": "settings-after"},
        {"send": temporary, "reply_to": "settings-after"},
        {"gate": "after-first-settings-error"},
        *start[2:], *needs, *final_turn(lab),
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    task = receipt["task_id"]
    lab.peers.wait_gate("codex", "after-first-settings-error")
    running = eventually(lambda: mcp.call("status", task_id=task), lambda row: (
        row.get("configuration", {}).get("thread_settings", {}).get("model", {}).get("reason")
        == "native_thread_settings_unavailable"
    ))
    before = details(mcp, task, "configuration", turn_id=running["turn_id"])
    assert before["thread_settings"]["model"]["reason"] == "native_thread_settings_unavailable"
    lab.peers.release("codex", "after-first-settings-error")
    completed = codex_answer(mcp, receipt)
    assert completed["turn_id"] == running["turn_id"]
    wire = details(mcp, task, "diagnostics", turn_id=completed["turn_id"])["wire_diagnostics"]["groups"]
    assert any(item["code"] == "native_turn_settings_read_failed" and item["affects_execution"] is False
               for item in wire)
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert len(lab.peers.received("codex", method="thread/read")) == (3 if retry_succeeds else 4)
    view = details(mcp, task, "configuration", turn_id=completed["turn_id"])
    model = view["thread_settings"]["model"]
    if retry_succeeds:
        assert model["value"] == "offline-after-start" and model["source"] == "thread/read"
        assert model["native_ref"]["operation_id"] == completed["operation_id"]
        assert view["thread_settings"]["reasoning_effort"]["value"] == "high"
    else:
        assert model["value"] is None and model["reason"] == "native_thread_settings_unavailable"
