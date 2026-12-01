"""§6.3 and §6.4 progress and ledger-backed usage on the public read path."""

from contextlib import closing
import json
import sqlite3

import pytest

from chancery.state.cutover import _fence
from tests.contract.mcp_cases import accepted, details, eventually, objects, retired, settled
from tests.contract.test_v024_codex_usage import complete_second_usage, first_usage_plan, second_usage_plan
from tests.contract.test_v024_migration import ACCOUNTS, USAGE_PROMPT, publish_native_usage
from tests.contract.v024_cases import connect, plan_acp
from tests.contract.v024_codex_cases import SECOND_TURN, begin_codex, codex_answer, final_turn, opening
from tests.contract.v025_cases import cli_json, discover
from tests.fixtures.v025_program import SENTINEL
from tests.peers.codex_frames import (
    TURN_ID, agent_message_steps, command_steps, frame, initialize_steps, model_rerouted,
    settings_updated, thread_steps, turn_steps,
)
from tests.unit.test_v026_codex_execution import read_steps


def test_codex_progress_is_bound_deduplicated_and_redacted(lab):
    mcp = connect(lab, codex=True)
    command_program = lab.directory / "private-path" / "probe"
    steps = [*opening(lab), *turn_steps(before_started="no-native-start"), {"gate": "native-started"}]
    for number in range(4):
        steps += command_steps(lab.workspace, command=f"{command_program} --value {SENTINEL}",
                               item_id=f"command-{number}")
    steps.extend(agent_message_steps(text="进" * 380, phase="commentary", item_id="offline-long"))
    steps += [{"send": frame("usage-first")}, {"gate": "progress-visible"}]
    steps.extend(agent_message_steps(text=f"Authorization: Bearer {SENTINEL}", phase="commentary",
                                     item_id="offline-private-comment"))
    steps += [{"gate": "private-comment"}, {"send": frame("usage-second", turn_id=SECOND_TURN)},
              {"gate": "foreign-frame"}, *final_turn(lab)]
    lab.peers.plan("codex", steps)
    receipt, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "no-native-start")
    task_id = receipt["task_id"]

    def read():
        return mcp.call("status", task_id=task_id)

    written = eventually(read, lambda state: state.get("write_status") == "written")
    assert "progress" in written, "status lacks the v0.2.5 progress snapshot"
    assert written["progress"]["waiting_start_seconds"] >= 0
    assert "running_seconds" not in written["progress"]
    lab.peers.release("codex", "no-native-start")
    lab.peers.wait_gate("codex", "native-started")
    bare = eventually(read, lambda state: "running_seconds" in state.get("progress", {}))
    assert bare["progress"]["running_seconds"] >= 0
    assert "waiting_start_seconds" not in bare["progress"] and "tokens" not in bare["progress"]
    lab.peers.release("codex", "native-started")
    lab.peers.wait_gate("codex", "progress-visible")
    before = eventually(read, lambda state: state.get("progress", {}).get("tool_calls") == 4
                        and "tokens" in state["progress"])
    progress = before["progress"]
    assert len(progress["recent_tools"]) == 3 and progress["latest_commentary"] == "进" * 300
    assert progress["last_activity_at"] and "provisional" in json.dumps(progress["tokens"])
    serialized = json.dumps(progress)
    assert "probe" in serialized and str(command_program.parent) not in serialized
    assert SENTINEL not in serialized and "--value" not in serialized
    later = eventually(read, lambda state: state["progress"]["running_seconds"] > progress["running_seconds"],
                       timeout=3)
    assert later["revision"] == before["revision"]
    assert mcp.call("status", task_id=task_id, since_revision=later["revision"])["unchanged"]

    lab.peers.release("codex", "progress-visible")
    lab.peers.wait_gate("codex", "private-comment")
    after = eventually(read, lambda state: state["revision"] != later["revision"])
    assert SENTINEL not in json.dumps(after)
    lab.peers.release("codex", "private-comment")
    lab.peers.wait_gate("codex", "foreign-frame")
    unchanged = mcp.call("wait", task_id=task_id, since_revision=after["revision"], seconds=0.1)
    assert unchanged["revision"] == after["revision"]
    assert read()["progress"]["last_activity_at"] == after["progress"]["last_activity_at"]
    lab.peers.release("codex", "foreign-frame")
    terminal = codex_answer(mcp, receipt)
    assert terminal["revision"] != after["revision"]


def report(lab, task):
    return cli_json(lab, "usage", "report", "--state-dir", lab.root, "--task-id", task)


def usage_row(payload, *, turn_id=None, operation_id=None):
    rows = [row for row in objects(payload) if "settlement" in row
            and (row.get("turn_id") == turn_id if turn_id else row.get("operation_id") == operation_id)]
    [row] = rows
    return row


def settlement(row):
    value = row["settlement"]
    return value.get("state", value.get("status")) if isinstance(value, dict) else value


def token_values(row):
    values = row.get("tokens", row.get("token_components"))
    assert isinstance(values, dict), row
    return values


def test_usage_matches_cli_original_turn_and_does_not_double_count(lab):
    mcp = connect(lab, codex=True)
    discover(mcp, "result", section="usage")
    lab.peers.plan("codex", first_usage_plan(lab))
    lab.peers.plan("codex", second_usage_plan(lab, reopen=True), connection=2)
    receipt, _ = begin_codex(mcp, lab, key="codex-usage", instruction="first accounting input")
    original = codex_answer(mcp, receipt, "first accounting answer")
    retired(lab, mcp, original["task_id"])
    next_turn = complete_second_usage(mcp, original, "codex-usage")
    task_id = original["task_id"]
    baseline = report(lab, task_id)
    all_usage = details(mcp, task_id, "usage", limit=83)
    for ref, native in ((original, TURN_ID), (next_turn, SECOND_TURN)):
        [cli] = [row for row in baseline["records"] if row["turn_id"] == ref["turn_id"]]
        scoped = details(mcp, task_id, "usage", turn_id=ref["turn_id"], limit=73)
        row = usage_row(scoped, turn_id=ref["turn_id"])
        assert row == usage_row(all_usage, turn_id=ref["turn_id"])
        assert row["native_turn_id"] == native
        assert settlement(row) == cli["state"] == "settled"
        for key, expected in cli["token_components"].items():
            assert token_values(row)[key] == expected
        configuration = details(mcp, task_id, "configuration", turn_id=ref["turn_id"])["turn_configuration"]
        assert cli["turn_configuration"] == row["turn_configuration"] == configuration
        assert {"requested", "thread_settings", "effective"} <= row.keys()
        assert row["effective"] == "unknown" or "unknown" in json.dumps(row["effective"])
        assert len([item for item in objects(scoped) if "settlement" in item and item.get("turn_id")]) == 1
    assert details(mcp, task_id, "usage") == all_usage
    assert report(lab, task_id)["totals"] == baseline["totals"]


def test_usage_keeps_requested_model_historical_settings_and_bound_reroute_distinct(lab):
    mcp = connect(lab, codex=True)
    discover(mcp, "result", section="usage")
    lab.peers.plan("codex", [
        *initialize_steps(),
        *thread_steps(lab.workspace, settings={"model": "thread-at-start", "reasoningEffort": "medium"}),
        *turn_steps(params={"model": "requested-offline-model", "effort": "high"}),
        *read_steps(lab, "requested-offline-model", "high", lab.directory / "fixture-rollout", "bound-settings"),
        model_rerouted(from_model="requested-offline-model", to_model="route-after-start"),
        settings_updated(lab.workspace, model="now-a-different-thread-setting"),
        *final_turn(lab, usage=("usage-first",)),
    ])
    first, _ = begin_codex(mcp, lab, model="requested-offline-model", reasoning_effort="high")
    end = codex_answer(mcp, first)
    row = usage_row(details(mcp, first["task_id"], "usage", turn_id=end["turn_id"]), turn_id=end["turn_id"])
    assert row["requested"] == {"model": "requested-offline-model", "reasoning_effort": "high"}
    assert row["thread_settings"]["model"] == "requested-offline-model"
    assert row["thread_settings"]["reasoning_effort"] == "high"
    assert "route-after-start" in json.dumps(row)
    assert "now-a-different-thread-setting" not in json.dumps(row["thread_settings"])
    assert row["effective"]["reasoning_effort"] == "unknown"


@pytest.mark.parametrize("provider", ("kimi", "dsh"))
def test_acp_conflict_and_no_bound_turn_keep_cli_settlement_and_scope(lab, provider):
    mcp = connect(lab)
    discover(mcp, "result", section="usage")
    lab.env["KIMI_CODE_HOME"] = str(lab.home / ".kimi-code")
    mcp.close()
    mcp = connect(lab)
    next_prompt = "No native accounting for the next offline operation"
    session = plan_acp(lab, provider, USAGE_PROMPT, followup=(next_prompt, "next text"))
    publish_native_usage(lab, provider, session)
    dispatch = accepted(mcp.dispatch(provider, instruction=USAGE_PROMPT), provider)
    task = dispatch["task_id"]
    original = settled(mcp, task)
    eventually(lambda: report(lab, task), lambda body: body["totals"]["total_tokens"] == ACCOUNTS[provider],
               timeout=8)
    second = accepted(mcp.call("followup", task_id=task, request_key="no-evidence", instruction=next_prompt),
                      provider)
    second_end = settled(mcp, task)
    unbound = eventually(lambda: report(lab, task),
                         lambda body: any(row.get("operation_id") == second["operation_id"]
                                          and row.get("turn_id") is None for row in body["pending"]), timeout=8)
    assert not [row for row in unbound["records"] if row.get("operation_id") == second["operation_id"]]

    # Force one observed ledger row to the supported conflict state without replacing its original refs.
    reason = "offline contradictory usage evidence"
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        changed = db.execute("UPDATE usage_record SET state='conflict',reason_json=? WHERE turn_id=?",
                             (json.dumps([reason]), original["turn_id"]))
        assert changed.rowcount == 1
    summary = report(lab, task)
    [bound] = [row for row in summary["records"] if row["turn_id"] == original["turn_id"]]
    [pending] = [row for row in summary["pending"] if row["operation_id"] == second["operation_id"]]
    assert bound["state"] == "conflict" and bound["total_tokens"] is None and reason in bound["unknown_limits"]
    assert pending["turn_id"] is None
    data = details(mcp, task, "usage", limit=73)
    conflict = usage_row(data, turn_id=original["turn_id"])
    assert settlement(conflict) == bound["state"] and reason in json.dumps(conflict)
    missing = usage_row(data, operation_id=second["operation_id"])
    assert missing["turn_id"] is None
    assert settlement(missing) == pending["state"]
    assert bound["turn_configuration"] == conflict["turn_configuration"] == details(
        mcp, task, "configuration", turn_id=original["turn_id"],
    )["turn_configuration"]
    assert pending["turn_configuration"] == details(
        mcp, task, "configuration", turn_id=second_end["turn_id"],
    )["turn_configuration"]
    scoped = details(mcp, task, "usage", turn_id=second_end["turn_id"])
    assert scoped["unbound"] == []
    [turn] = scoped["turns"]
    assert turn["turn_id"] == second_end["turn_id"]
    assert turn["unknown_limits"] == ["no bound usage record"]
    assert report(lab, task)["totals"] == summary["totals"]
    assert mcp.close() == 0

    _fence(lab.root, "a" * 32, "read_only")
    sealed = lab.cli("state", "read", "--state-dir", lab.root, "--task-id", task, "--turn-id", turn["turn_id"],
                     "--section", "usage", "--limit", "16000")
    assert sealed.returncode == 0, sealed.stdout or sealed.stderr
    page = json.loads(sealed.stdout)
    assert page["source"] == "usage" and page["turn_id"] == turn["turn_id"] and page["eof"]
    assert json.loads(page["text"]) == scoped
