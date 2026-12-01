"""Public per-turn configuration, transcript and progress agree with original evidence."""

from contextlib import closing
from datetime import UTC, datetime
import json
from pathlib import Path

import pytest

from chancery.guide import configuration_result_args
from chancery.hosts import claude, events
from chancery.hosts.render import notification_frame
from chancery.state import State
from chancery.state.codex_extension import evidence_ref
from chancery.state.v026 import OperationRef
from chancery.state.v026_store import observations
from fixtures.hosts.interaction_wire import prefix, terminal_steps, update
from tests.contract.mcp_cases import (
    accepted, chunk, db_read, details, eventually, native_recv, native_result, pages, plan_acp_resume, prompt, ref,
    retired, settled,
)
from tests.contract.test_v025_admission import (
    READ_ONLY, READ_ONLY_NATIVE, codex_service, permission_opening, permission_turn,
)
from tests.contract.test_v026_native_watch import _watch_argv, _watch_env
from tests.contract.v024_cases import connect
from tests.contract.v024_codex_cases import SECOND_TURN, begin_codex, codex_answer, final_turn, opening
from tests.fixtures.state_programs import migrate_to_schema4, use_command, v025_command
from tests.peers.codex_frames import (
    THREAD_ID, TURN_ID, command_steps, frame, history_steps, initialize_steps, resume_steps, settings_updated, turn_steps,
)
from tests.peers.control import startup_steps
from tests.unit.test_v026_codex_execution import read_steps, rollout_file, write_rollout


@pytest.mark.parametrize("provider", ("dsh", "kimi", "codex"))
def test_migrated_current_configuration_keeps_original_metadata(lab, v025_command, provider):
    codex = provider == "codex"
    args = ("--codex-allow-permission", "read-only/on-request") if codex else ()
    if codex:
        lab.peers.plan("codex", [
            *permission_opening(lab, READ_ONLY, READ_ONLY_NATIVE),
            *permission_turn(READ_ONLY, READ_ONLY_NATIVE),
            *final_turn(lab),
        ])
        lab.peers.plan("codex", [
            *initialize_steps(),
            *resume_steps(lab.workspace, settings={**READ_ONLY_NATIVE, "approvalsReviewer": "user"}),
            *permission_turn(READ_ONLY, READ_ONLY_NATIVE, turn_id=SECOND_TURN),
            *final_turn(lab, turn_id=SECOND_TURN, text="successor reply"),
        ], connection=2)
        keys = ("thread_id", "version", "configuration_scope", "native_record_ref",
                "native", "model_provider", "sandbox", "approval_policy", "approvals_reviewer", "permissions",
                "effective_model", "effective_reasoning_effort", "effective_cwd")
    else:
        startup, session = prefix(lab, provider)
        lab.peers.plan(provider, [*startup, *terminal_steps(session, "original reply")])
        lab.peers.plan(provider, [
            *startup_steps(provider, lab.workspace, session_id=session, resume=True),
            prompt(session, "next", "next"),
            chunk(provider, session, "successor reply", message="next-message"),
            native_result("next", stopReason="end_turn"),
        ], connection=2)
        keys = ("session_id", "session_start_method", "agent_info", "capabilities", "config_options",
                "effective_model", *(("model_execution", "permission_policy") if provider == "dsh" else ("mode",)))
    with use_command(lab, v025_command):
        old = connect(lab, *args, codex=codex)
        if codex:
            receipt, _ = begin_codex(old, lab, permissions=READ_ONLY)
            original = codex_answer(old, receipt)
        else:
            receipt = accepted(old.dispatch(provider), provider)
            original = settled(old, receipt["task_id"])
        task, turn = original["task_id"], original["turn_id"]
        archived = details(old, task, "configuration")
        assert old.close() == 0

    expected = {key: archived[key] for key in keys}
    lab.root = migrate_to_schema4(lab, v025_command)
    current = codex_service(lab, ("read-only/on-request",)) if codex else connect(lab)
    read = configuration_result_args(original)
    assert read == {"task_id": task, "turn_id": turn, "section": "configuration"}
    _, text = pages(current, "result", limit=512, **read)
    upgraded = json.loads(text)
    assert upgraded == details(current, task, "configuration", limit=512)
    assert {key: upgraded[key] for key in keys if key in upgraded} == expected
    for field in upgraded["turn_configuration"]["effective"]["fields"].values():
        assert (field["level"], field["value"], field["reason"]) == ("unknown", None, "missing_legacy_evidence")
        assert ref(field["binding"]) == ref(original)

    follow_args = {"model": '["deepseek-account","deepseek-v4-pro"]'} if provider == "dsh" else {}
    follow = accepted(current.call("followup", task_id=task, instruction="next", request_key="next",
                                   **follow_args), provider)
    if codex:
        later = codex_answer(current, follow, text="successor reply", turn_id=SECOND_TURN)
    else:
        later = settled(current, task)
    assert later["turn_id"] != turn and later["operation_id"] == follow["operation_id"]
    successor = details(current, task, "configuration", turn_id=later["turn_id"], limit=512)
    if codex:
        assert successor["approvals_reviewer"] == "user" != upgraded["approvals_reviewer"]
        assert successor["native_record_ref"] != upgraded["native_record_ref"]
    else:
        assert successor["session_start_method"] == {"kimi": "session/load", "dsh": "session/resume"}[provider]
        if provider == "dsh":
            assert successor["effective_model"] == follow_args["model"] != upgraded["effective_model"]
    assert details(current, task, "configuration", turn_id=turn, limit=512) == upgraded


def test_migrated_current_configuration_omits_late_unbound_codex_settings(lab, v025_command):
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *final_turn(lab),
        {"gate": "late-settings"},
        settings_updated(lab.workspace, model="late-unbound", approvalsReviewer="user"),
    ])
    with use_command(lab, v025_command):
        old = connect(lab, codex=True)
        receipt, _ = begin_codex(old, lab)
        original = codex_answer(old, receipt)
        task, turn = original["task_id"], original["turn_id"]
        lab.peers.wait_gate("codex", "late-settings")
        assert details(old, task, "configuration")["effective_model"] != "late-unbound"
        lab.peers.release("codex", "late-settings")
        late_event = """
            SELECT e.event_id FROM codex_evidence e
            JOIN codex_task_turn t USING (task_id, operation_id, connection_id)
            WHERE t.turn_id=? AND e.turn_id IS NULL AND e.event_id>t.terminal_seq
              AND e.kind='native_record' AND json_extract(CAST(e.payload AS TEXT), '$.method')='thread/settings/updated'
        """
        [(event_id,)] = eventually(lambda: db_read(lab, late_event, (turn,)), bool)
        assert old.close() == 0

    lab.root = migrate_to_schema4(lab, v025_command)
    # Exercise a legacy head that points to a real frame captured after the original turn finished.
    with closing(State(lab.root)) as state, state.write() as db:
        reference = evidence_ref(db.execute("SELECT * FROM codex_evidence WHERE event_id=?", (event_id,)).fetchone())
        db.execute("""
            UPDATE codex_task SET head_json=json_set(head_json,
                '$.configuration.native_record_ref',json(?), '$.configuration.native.model','late-unbound',
                '$.configuration.effective_model','late-unbound') WHERE task_id=?
        """, (json.dumps(reference), task))
    current = connect(lab, codex=True)
    upgraded = details(current, task, "configuration", turn_id=turn, limit=512)
    assert upgraded == details(current, task, "configuration", limit=512)
    assert upgraded["thread_id"] == THREAD_ID
    assert {"native", "native_record_ref", "approvals_reviewer"}.isdisjoint(upgraded)
    assert upgraded["turn_configuration"]["thread_settings"]["model"]["reason"] == "missing_legacy_evidence"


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
    assert {"agent_info", "capabilities", "config_options"} <= before.keys()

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
    assert before["permission_policy"] and before["model_execution"] == "not_verified_by_configuration"
    usage = details(mcp, task_id, "usage", limit=16000)
    rows = {row["turn_id"]: row for row in usage["turns"]}
    for head, receipt, model, effort in ((original, launched, first_model, "high"), (end, newer, next_model, "low")):
        turn = head["turn_id"]
        view = details(mcp, task_id, "configuration", turn_id=turn)
        assert view["requested"]["model"] == model and view["requested"]["reasoning_effort"] == effort
        configuration = view["turn_configuration"]
        assert configuration == rows[turn]["turn_configuration"]
        assert configuration["thread_settings"]["model"]["value"] == model
        assert configuration["thread_settings"]["reasoning_effort"]["value"] == effort
        assert rows[turn]["thread_settings"] == {"model": model, "reasoning_effort": effort}
        assert (view["effective_model"], view["effective_reasoning_effort"]) == (model, effort)
        assert view["effective"] == rows[turn]["effective"] == dict(model="unknown", reasoning_effort="unknown")
        report = lab.cli("usage", "report", "--state-dir", lab.root, "--task-id", task_id)
        assert report.returncode == 0, report.stderr
        [pending] = [row for row in json.loads(report.stdout)["pending"] if row["operation_id"] == head["operation_id"]]
        assert pending["turn_configuration"] == configuration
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
    assert (third_view["effective_model"], third_view["effective_reasoning_effort"]) == (next_model, "low")
    retired(lab, mcp, task_id, epoch=3)
    mcp.call("close", task_id=task_id)
    eventually(lambda: mcp.call("status", task_id=task_id), lambda row: row.get("native_session_closed"))
    assert details(mcp, task_id, "configuration", turn_id=changed_turn, limit=512) == before
    assert details(mcp, task_id, "configuration", turn_id=third["turn_id"]) == third_view


def test_completion_reads_actual_configuration_by_original_turn_and_step(lab):
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, *terminal_steps(session, "first result")])
    plan_acp_resume(lab, "kimi", session, [
        prompt(session, "next", "next"), chunk("kimi", session, "second result"),
        native_result("next", stopReason="end_turn"),
    ])
    mcp = connect(lab)
    task = accepted(mcp.dispatch("kimi"), "kimi")["task_id"]
    first = settled(mcp, task)
    retired(lab, mcp, task)
    accepted(mcp.call("followup", task_id=task, request_key="next", instruction="next"), "kimi")
    later = settled(mcp, task)
    retired(lab, mcp, task, epoch=2)
    first_op = OperationRef("kimi", task, first["operation_id"])
    with closing(State(lab.root)) as state, state.write() as db:
        configuration = observations.configuration(db, first_op, first["turn_id"])
        effective = configuration["effective"]
        missing = effective["fields"]["model"]
        model = {**missing, "value": "observed-model", "level": "native_turn_config",
                 "source": "fixture/native-turn", "observed_at": "2026-12-02T00:00:00Z"}
        model.pop("reason", None)
        effective["fields"]["model"] = model
        effective["steps"] = [
            {"step_ref": "first-step", "fields": {"model": {
                **model, "binding": {**model["binding"], "step_ref": "first-step"},
            }}},
            {"step_ref": "second-step", "fields": {"reasoning_effort": {
                **model, "value": "low", "source": "fixture/step-settings",
                "binding": {**model["binding"], "step_ref": "second-step"},
            }}},
        ]
        observations.record_configuration(db, first_op, first["turn_id"], configuration)
        # Represent a compatibility value saved before original-turn evidence was recorded.
        db.execute("""
            UPDATE v026_operation SET selection_json=NULL,policy_revision=NULL,fingerprint_version=1
            WHERE operation_id=?
        """, (later["operation_id"],))
        db.execute("UPDATE v026_turn_configuration SET effective_json='{}' WHERE turn_id=?", (later["turn_id"],))
        db.execute("UPDATE turn SET outcome_json=json_set(outcome_json,'$.effective_reasoning_effort','high') WHERE turn_id=?",
                   (later["turn_id"],))
        event, = [row for row in events.current(db, state.state_root_id, first_op, at=datetime.now(UTC))
                  if row["kind"] == "completed"]
        item = events.reminder_item(db, event)

    mixed = mcp.call("wait", tasks=[ref(first), ref(later)], seconds=0)
    assert [ref(head) for head in mixed["completed"]] == [ref(first), ref(later)]
    assert mcp.call("wait", task_id=task, seconds=0)["configuration_read"] == mixed["completed"][1]["configuration_read"]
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
    assert json.loads(text)["turn_configuration"] == configuration
    actual = configuration["effective"]
    assert actual["fields"]["model"]["value"] == "observed-model"
    assert actual["fields"]["reasoning_effort"]["level"] == "unknown"
    for step, field in zip(actual["steps"], ("model", "reasoning_effort"), strict=True):
        assert set(step["fields"]) == {field}
        assert step["fields"][field]["binding"]["step_ref"] == step["step_ref"]
        assert step["fields"][field]["binding"]["operation_id"] == first["operation_id"]

    read = mixed["completed"][1]["configuration_read"]
    page, text = pages(mcp, read["tool"], limit=128, **read["arguments"])
    assert ref(page) == ref(later)
    legacy = json.loads(text)
    assert legacy["effective"]["reasoning_effort"] == "high"
    same_turn = legacy["turn_configuration"]["effective"]["fields"]["reasoning_effort"]
    assert (same_turn["value"], same_turn["level"], same_turn["reason"]) == (None, "unknown", "missing_legacy_evidence")
    assert same_turn["binding"]["turn_id"] == later["turn_id"]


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
        *final_turn(lab, hints=({"send": usage},)),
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
    ], connection=2)
    mcp = connect(lab, codex=True)
    original, _ = begin_codex(mcp, lab, model=first[0], reasoning_effort=first[1])
    first_end = codex_answer(mcp, original)
    task = first_end["task_id"]
    retired(lab, mcp, task)
    first_config = details(mcp, task, "configuration", turn_id=first_end["turn_id"], limit=512)
    assert first_config["thread_id"] == THREAD_ID
    assert {"native", "native_record_ref", "configuration_scope", "version"} <= first_config.keys()
    next_turn = accepted(mcp.call("followup", task_id=task, request_key="next-model", instruction="cold turn",
                                  model=second[0], reasoning_effort=second[1]), "codex")
    next_end = codex_answer(mcp, next_turn, turn_id=SECOND_TURN)
    retired(lab, mcp, task, epoch=2)
    assert details(mcp, task, "configuration", turn_id=first_end["turn_id"], limit=512) == first_config
    cli = lab.cli("usage", "report", "--state-dir", lab.root, "--provider", "codex", "--task-id", task)
    assert cli.returncode == 0, cli.stderr
    report = json.loads(cli.stdout)
    [record] = report["records"]
    assert (record["total_tokens"], record["state"], record["turn_id"]) == (443_498, "settled", first_end["turn_id"])
    assert record["model"] is None  # The meter did not identify a model.
    for head, settings in ((first_end, first), (next_end, second)):
        turn_id = head["turn_id"]
        read = details(mcp, task, "configuration", turn_id=turn_id)
        rows = details(mcp, task, "usage", turn_id=turn_id)["turns"]
        [row] = [entry for entry in (*report["records"], *report["pending"]) if entry.get("turn_id") == turn_id]
        assert read["turn_configuration"] == row["turn_configuration"] == rows[0]["turn_configuration"]
        assert (read["effective_model"], read["effective_reasoning_effort"]) == settings
        assert (read["requested"]["model"], read["requested"]["reasoning_effort"]) == settings
        for key, field in (("model", settings[0]), ("reasoning_effort", settings[1])):
            assert read["thread_settings"][key] == read["effective"][key] == field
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
                      lambda row: row.get("progress", {}).get("latest_commentary") == "I found it.")
    original = details(mcp, task_id, "transcript", turn_id=head["turn_id"], limit=25)
    assert [entry["kind"] for entry in original["entries"]] == ["agent_text", "plan", "tool", "agent_text"]
    assert "hidden fixture" not in json.dumps(original)
    assert head["progress"]["plan"] == [{"step": "Read the inputs", "status": "in_progress"}]
    lab.peers.release("kimi", "before-end")
    assert settled(mcp, task_id)["turn_id"] == head["turn_id"]


def test_codex_optional_read_extension_is_informational_and_keeps_the_original_answer(lab):
    history = history_steps(lab.workspace)
    history[0]["respond_to"]["send"]["result"]["thread"]["fixtureOptionalField"] = "ignored"
    setup = opening(lab)
    setup[-2]["send"]["result"]["thread"]["fixtureOptionalField"] = "ignored"
    setup[-1]["send"]["params"]["thread"]["fixtureOptionalField"] = "ignored"
    setup[-2:] = reversed(setup[-2:])
    finish = final_turn(lab)
    for step in finish:
        rule = step.get("respond_to", {})
        if rule.get("recv", {}).get("method") == "thread/items/list":
            rule["send"]["result"]["fixtureOptionalField"] = "ignored"
    lab.peers.plan("codex", [*setup, *history, *turn_steps(), *finish])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    head = codex_answer(mcp, receipt, thread_id=THREAD_ID)
    diagnostics = head["diagnostic_summary"]
    assert {row["method"] for row in diagnostics if row["code"] == "native_payload_unrecognized"} == {
        "thread/start", "thread/started", "thread/read", "thread/items/list",
    }
    for diagnostic in diagnostics:
        if diagnostic["method"] == "thread/started":
            assert "write_status" not in diagnostic
        else:
            assert (diagnostic["write_status_scope"], diagnostic["write_status"]) == ("native_rpc", "written")
    assert (head["write_status_scope"], head["write_status"]) == ("business_action", "written")
    assert any(row["code"] == "native_payload_unrecognized" and row["severity"] == "info"
               and row["affects_execution"] is False for row in diagnostics)
    assert not any(row["code"] == "native_payload_unrecognized" and row["severity"] == "error" for row in diagnostics)
    [record] = details(mcp, receipt["task_id"], "diagnostics")["diagnostics"]
    assert record["diagnostic_summary"] == diagnostics
    assert (record["delivery"]["write_status_scope"], record["delivery"]["write_status"]) == ("business_action", "written")
    [turn] = details(mcp, receipt["task_id"], "turns", turn_id=head["turn_id"])["turns"]
    assert turn["diagnostic_summary"] == diagnostics

    status = mcp.call("status", task_id=receipt["task_id"])
    assert status["diagnostic_summary"] == diagnostics
    assert status["write_status"] == "written"
    audit = eventually(
        lambda: mcp.call("info", section="calls", provider="codex")["records"],
        lambda rows: any(row["tool"] == "status" and row["operation_id"] == head["operation_id"] for row in rows),
    )
    [output] = [row["output"] for row in audit
                if row["tool"] == "status" and row["operation_id"] == head["operation_id"]][:1]
    assert output["write_status_scope"] == "mcp_response" and output["write_status"] == "flushed"
    assert output["operation_delivery"] == {"write_status_scope": "business_action", "write_status": "written"}
    assert output["diagnostic_summary"] == diagnostics

    with closing(State(lab.root)) as state, state.read() as db:
        operation = OperationRef("codex", head["task_id"], head["operation_id"])
        [event] = events.current(db, state.state_root_id, operation, at=datetime.now(UTC))
        assert event["kind"] == "completed"
        item = events.reminder_item(db, event)
    # Claude has its own renderer. Codex, Kimi and DSH use notification_frame.
    claude_frame, _ = claude._frame(item)
    assert json.loads(claude_frame)["diagnostics"] == diagnostics
    full = json.loads(notification_frame(item, ceiling=32768))
    assert full["diagnostics"] == diagnostics
    compact = notification_frame(item, ceiling=1024)
    assert len(compact) <= 1024
    compact = json.loads(compact)
    assert compact["ref"] == full["ref"]
    assert compact["diagnostics"] and all(row in diagnostics for row in compact["diagnostics"])


def test_codex_failed_settings_read_keeps_its_write_separate_from_the_unsent_prompt(lab):
    lab.peers.plan("codex", [
        *opening(lab),
        {"recv": {"method": "thread/read", "params": {"threadId": THREAD_ID}}, "capture_id": "before-prompt"},
        {"send": {"result": {"thread": {"id": None}}}, "reply_to": "before-prompt"},
    ])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    task = receipt["task_id"]
    head = eventually(lambda: mcp.call("wait", task_id=task, seconds=0.1),
                      lambda head: head.get("state") == "failed")
    assert head["acceptance"] == "prompt_not_sent"
    assert (head["write_status_scope"], head["write_status"]) == ("business_action", "not_written")
    diagnostic = head["diagnostic"]
    assert (diagnostic["method"], diagnostic["code"]) == ("thread/read", "native_protocol_unsupported")
    assert (diagnostic["write_status_scope"], diagnostic["write_status"]) == ("native_rpc", "written")
    assert head["diagnostic_summary"][0]["severity"] == "error"
    assert not lab.peers.received("codex", method="turn/start")
    [original] = details(mcp, task, "diagnostics")["diagnostics"]
    assert original["diagnostic"] == diagnostic
    assert original["delivery"]["write_status"] == "not_written"
    [turn] = details(mcp, task, "turns", turn_id=head["turn_id"])["turns"]
    assert ref(turn) == ref(head)
    assert turn["diagnostic_summary"] == head["diagnostic_summary"]

    audit = eventually(
        lambda: mcp.call("info", section="calls", provider="codex")["records"],
        lambda rows: any(row["tool"] == "wait" and row["operation_id"] == head["operation_id"]
                         and row["output"].get("diagnostic") for row in rows),
    )
    output = next(row["output"] for row in audit if row["tool"] == "wait"
                  and row["operation_id"] == head["operation_id"] and row["output"].get("diagnostic"))
    assert (output["write_status_scope"], output["write_status"]) == ("mcp_response", "flushed")
    assert output["operation_delivery"] == {"write_status_scope": "business_action", "write_status": "not_written"}
    assert output["diagnostic"] == {key: diagnostic[key] for key in (
        "code", "method", "native_record_ref", "write_status", "write_status_scope",
    )}

    with closing(State(lab.root)) as state, state.read() as db:
        operation = OperationRef("codex", task, head["operation_id"])
        [event] = events.current(db, state.state_root_id, operation, at=datetime.now(UTC))
        assert event["kind"] == "start_failed"
        item = events.reminder_item(db, event)
    claude_frame, _ = claude._frame(item)
    for frame in (claude_frame, notification_frame(item, ceiling=32768)):
        notice = json.loads(frame)
        assert (notice["write_status_scope"], notice["write_status"]) == ("business_action", "not_written")
        assert notice["diagnostics"] == head["diagnostic_summary"]


@pytest.mark.parametrize("retry_succeeds", (True, False))
def test_codex_retries_transient_settings_read_on_the_bound_writer(lab, retry_succeeds):
    thread = history_steps(lab.workspace)[0]["respond_to"]["send"]["result"]["thread"]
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
        *opening(lab),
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
    running = eventually(lambda: mcp.call("status", task_id=task), lambda row: row.get("turn_id"))
    before = details(mcp, task, "configuration", turn_id=running["turn_id"])
    assert before["turn_configuration"]["thread_settings"]["model"]["reason"] == "native_thread_settings_unavailable"
    lab.peers.release("codex", "after-first-settings-error")
    completed = codex_answer(mcp, receipt)
    assert completed["turn_id"] == running["turn_id"]
    assert any(item["code"] == "native_turn_settings_read_failed" and item["affects_execution"] is False
               for item in completed["diagnostic_summary"])
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert len(lab.peers.received("codex", method="thread/read")) == (3 if retry_succeeds else 4)
    view = details(mcp, task, "configuration", turn_id=completed["turn_id"])
    configuration = view["turn_configuration"]
    assert configuration["effective"]["fields"]["model"]["value"] is None
    model = configuration["thread_settings"]["model"]
    if retry_succeeds:
        assert model["value"] == "offline-after-start" and model["source"] == "thread/read"
        assert model["binding"]["turn_id"] == completed["turn_id"]
        assert configuration["thread_settings"]["reasoning_effort"]["value"] == "high"
    else:
        assert model["value"] is None and model["reason"] == "native_thread_settings_unavailable"
