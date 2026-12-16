"""§6.3 and §6.4 progress and ledger-backed usage on the public read path."""

from contextlib import closing
import json
import sqlite3

import pytest

from tests.contract.mcp_cases import accepted, details, eventually, pages, settled
from tests.contract.test_v024_codex_usage import complete_second_usage, first_usage_plan, second_usage_plan
from tests.fixtures.recorded_usage import ACCOUNTS, USAGE_PROMPT, publish_native_usage
from tests.contract.v024_cases import connect, plan_acp
from tests.contract.v024_codex_cases import SECOND_TURN, begin_codex, codex_answer, final_turn, opening
from tests.contract.v025_cases import cli_json, discover
from tests.fixtures.v025_program import SENTINEL
from tests.peers.codex_frames import (
    THREAD_ID, TURN_ID, agent_message_steps, command_steps, frame, initialize_steps, model_rerouted,
    settings_updated, thread_steps, turn_steps,
)
from tests.unit.codex_service_cases import child_probe


def test_codex_progress_is_bound_deduplicated_and_redacted(lab):
    preview_due = lab.directory / "preview-due"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic
        from chancery.state.modeb_projection import TurnProjection

        initialize = TurnProjection.__init__
        marker = Path({str(preview_due)!r})

        def controlled_preview_clock(self, state, ref, native, **kwargs):
            real_clock = kwargs.pop("clock", monotonic)
            initialize(self, state, ref, native,
                       clock=lambda: real_clock() + (31 if marker.exists() else 0), **kwargs)

        TurnProjection.__init__ = controlled_preview_clock
    """)
    mcp = connect(lab, codex=True, env=env)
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
    assert written["progress"]["phase"] == "starting"
    assert written["progress"]["through_seq"] >= written["progress"]["last_durable_seq"]
    lab.peers.release("codex", "no-native-start")
    lab.peers.wait_gate("codex", "native-started")
    bare = eventually(read, lambda state: state["progress"]["through_seq"] > written["progress"]["through_seq"])
    assert bare["state"] == "running" and bare["turn_id"] == written["turn_id"]
    lab.peers.release("codex", "native-started")
    lab.peers.wait_gate("codex", "progress-visible")
    before = eventually(read, lambda state: state["progress"]["through_seq"] > bare["progress"]["through_seq"])
    progress = before["progress"]
    assert progress["phase"] == "running" and progress["activity"]["seq"] > bare["progress"]["through_seq"]
    serialized = json.dumps(progress)
    assert str(command_program.parent) not in serialized
    assert SENTINEL not in serialized and "--value" not in serialized
    later = eventually(read, lambda row: mcp.call("status", task_id=task_id, since_revision=row["revision"]).get("unchanged"))
    assert mcp.call("status", task_id=task_id, since_revision=later["revision"])["unchanged"]

    preview_due.touch()
    lab.peers.release("codex", "progress-visible")
    lab.peers.wait_gate("codex", "private-comment")
    after = eventually(read, lambda state: state["revision"] != later["revision"])
    assert after["progress"]["through_seq"] > later["progress"]["through_seq"]
    assert SENTINEL not in json.dumps(after)
    settled_preview = eventually(read, lambda row: mcp.call(
        "status", task_id=task_id, since_revision=row["revision"],
    ).get("unchanged"))
    assert settled_preview["progress"]["through_seq"] >= after["progress"]["through_seq"]
    assert SENTINEL not in json.dumps(settled_preview)
    lab.peers.release("codex", "private-comment")
    lab.peers.wait_gate("codex", "foreign-frame")
    unchanged = mcp.call("wait", task_id=task_id, since_revision=settled_preview["revision"], seconds=0.1)
    assert unchanged["revision"] == settled_preview["revision"]
    assert read()["progress"].get("activity") == settled_preview["progress"].get("activity")
    lab.peers.release("codex", "foreign-frame")
    terminal = codex_answer(mcp, receipt)
    assert terminal["revision"] != settled_preview["revision"]


def report(lab, task):
    return cli_json(lab, "usage", "report", "--state-dir", lab.root, "--task-id", task)


def public_configuration(config):
    return {**config, "effective": {key: value for key, value in config["effective"].items() if key != "program"}}


def test_usage_matches_cli_original_turn_and_does_not_double_count(lab):
    mcp = connect(lab, codex=True)
    discover(mcp, "result", section="usage")
    lab.peers.plan("codex", first_usage_plan(lab))
    lab.peers.plan("codex", second_usage_plan(lab, reopen=True), connection=2)
    receipt, _ = begin_codex(mcp, lab, key="codex-usage", instruction="first accounting input")
    original = codex_answer(mcp, receipt, "first accounting answer")
    assert mcp.close() == 0
    mcp = connect(lab, codex=True)
    next_turn = complete_second_usage(mcp, original, "codex-usage")
    task_id = original["task_id"]
    baseline = report(lab, task_id)
    latest_usage = details(mcp, task_id, "usage", turn_id=next_turn["turn_id"], limit=83)
    for ref, native in ((original, TURN_ID), (next_turn, SECOND_TURN)):
        [cli] = [row for row in baseline["records"] if row["turn_id"] == ref["turn_id"]]
        page, payload = pages(mcp, "result", task_id=task_id, section="usage", turn_id=ref["turn_id"], limit=73)
        scoped = json.loads(payload)
        assert page["turn_id"] == ref["turn_id"] and page["operation_id"] == ref["operation_id"]
        [bound] = [row for row in details(mcp, task_id, "turns") if row["turn_id"] == ref["turn_id"]]
        assert bound["native_turn_id"] == native
        assert scoped["state"] == cli["state"] == "settled"
        native_keys = {"cache_write_tokens": "cache_write_input_tokens", "reasoning_output_tokens": "reasoning_tokens"}
        for key, expected in cli["token_components"].items():
            assert scoped["parts"][native_keys.get(key, key)] == expected
        configuration = details(mcp, task_id, "configuration", turn_id=ref["turn_id"])
        assert configuration["thread_id"] == THREAD_ID
        assert public_configuration(cli["turn_configuration"]) == configuration
        assert scoped["turn_configuration"] == configuration
        assert len(scoped["units"]) == 1 and scoped["units"][0]["basis"]["turn_id"] == ref["turn_id"]
    assert details(mcp, task_id, "usage") == latest_usage
    assert report(lab, task_id)["totals"] == baseline["totals"]


def test_usage_keeps_requested_model_historical_settings_and_bound_reroute_distinct(lab):
    mcp = connect(lab, codex=True)
    discover(mcp, "result", section="usage")
    lab.peers.plan("codex", [
        *initialize_steps(),
        *thread_steps(lab.workspace, settings={"model": "thread-at-start", "reasoningEffort": "medium"}),
        *turn_steps(params={"model": "requested-offline-model", "effort": "high"}),
        model_rerouted(from_model="requested-offline-model", to_model="route-after-start"),
        settings_updated(lab.workspace, model="now-a-different-thread-setting"),
        *final_turn(lab, usage=("usage-first",)),
    ])
    first, _ = begin_codex(mcp, lab, model="requested-offline-model", reasoning_effort="high")
    end = codex_answer(mcp, first)
    config = details(mcp, first["task_id"], "configuration", turn_id=end["turn_id"])
    for key, value in {"model": "requested-offline-model", "reasoning_effort": "high"}.items():
        assert config["requested"]["resolved"][key] == value
        assert config["thread_settings"][key]["value"] == value
    assert config["effective"]["model"]["value"] == "route-after-start"
    assert config["effective"]["model"]["native_ref"]["operation_id"] == end["operation_id"]
    assert "now-a-different-thread-setting" not in json.dumps(config)
    usage = details(mcp, first["task_id"], "usage", turn_id=end["turn_id"])
    assert usage["turn_configuration"] == config
    assert usage["units"][0]["basis"]["turn_id"] == end["turn_id"]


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
                                          for row in body["pending"]), timeout=8)
    assert not [row for row in unbound["records"] if row.get("operation_id") == second["operation_id"]]

    # Force one observed ledger row to the supported conflict state without replacing its original refs.
    reason = "offline contradictory usage evidence"
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        changed = db.execute("""
            UPDATE usage_ledger SET state='conflict',basis=json_set(basis,'$.conflict',?)
            WHERE kind='unit' AND op=(SELECT op FROM turn WHERE turn_id=?)
        """, (reason, original["turn_id"]))
        assert changed.rowcount == 1
    summary = report(lab, task)
    [bound] = [row for row in summary["records"] if row["turn_id"] == original["turn_id"]]
    [pending] = [row for row in summary["pending"] if row["operation_id"] == second["operation_id"]]
    assert bound["state"] == "conflict" and bound["total_tokens"] is None and reason in bound["unknown_limits"]
    assert pending["turn_id"] == second_end["turn_id"]
    conflict = details(mcp, task, "usage", turn_id=original["turn_id"], limit=73)
    assert conflict["state"] == bound["state"] and reason in json.dumps(conflict)
    original_config = details(mcp, task, "configuration", turn_id=original["turn_id"])
    assert original_config["session_id"] == session and original_config["session_start_method"] == "session/new"
    assert public_configuration(bound["turn_configuration"]) == conflict["turn_configuration"] == original_config
    scoped = details(mcp, task, "usage", turn_id=second_end["turn_id"])
    second_config = details(mcp, task, "configuration", turn_id=second_end["turn_id"])
    assert second_config["session_id"] == session
    assert second_config["session_start_method"] == {"kimi": "session/load", "dsh": "session/resume"}[provider]
    assert public_configuration(pending["turn_configuration"]) == scoped["turn_configuration"] == second_config
    assert scoped["units"] == [] and scoped["parts"] == {} and scoped["state"] == pending["state"]
    assert report(lab, task)["totals"] == summary["totals"]
    assert mcp.close() == 0

    sealed = lab.cli("state", "read", "--state-dir", lab.root, "--task-id", task, "--turn-id", second_end["turn_id"],
                     "--section", "usage", "--limit", "16000")
    assert sealed.returncode == 0, sealed.stdout or sealed.stderr
    page = json.loads(sealed.stdout)
    assert page["source"] == "usage" and page["turn_id"] == second_end["turn_id"] and page["eof"]
    assert json.loads(page["text"]) == scoped
