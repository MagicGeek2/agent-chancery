"""Codex delegate token settlement and separation from caller imports."""

from collections import defaultdict
import json

import pytest

from mcp_cases import accepted, codex_evidence_rows, db_read, details, eventually, ref
from peers.codex_frames import TURN_ID, frame, history_steps, initialize_steps, resume_steps, terminal_turn, turn_steps
from v024_cases import connect
from v024_codex_cases import SECOND_TURN, begin_codex, codex_answer, final_item, final_turn, opening
from v024_migration_evidence import codex_original


pytestmark = pytest.mark.v024("integration")


FIRST_BILL = 41_627
SECOND_BILL = 27_109
CALLER_ID = "offline-caller-codex-thread"
COUNTERS = {
    "total_tokens": "totalTokens",
    "input_tokens": "inputTokens",
    "cache_read_tokens": "cachedInputTokens",
    "cache_write_tokens": "cacheWriteInputTokens",
    "output_tokens": "outputTokens",
    "reasoning_output_tokens": "reasoningOutputTokens",
}


def cc08_usage():
    first = frame("usage-first", turn_id=TURN_ID)
    final = frame("usage-first-final", turn_id=TURN_ID)
    for update, recent, cumulative in (
        (first, (19_902, 61), (19_902, 61)),
        (final, (20_063, 267), (39_965, 328)),
    ):
        usage = update["params"]["tokenUsage"]
        for name, (incoming, outgoing) in (("last", recent), ("total", cumulative)):
            usage[name].update(inputTokens=incoming, outputTokens=outgoing, totalTokens=incoming + outgoing,
                               cachedInputTokens=0, reasoningOutputTokens=0, cacheWriteInputTokens=0)
    return first, final


def cli_body(lab, *args):
    run = lab.cli(*args)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)


def report_codex(lab, task_id=None):
    args = ("--task-id", task_id) if task_id else ()
    return cli_body(lab, "usage", "report", "--state-dir", lab.root, "--provider", "codex", *args)


def settled_rounds(report):
    rounds = defaultdict(int)
    for row in report["records"]:
        if row["task_id"] is not None and row["state"] == "settled":
            assert row["source_refs"], row
            rounds[row["task_id"], row["operation_id"], row["turn_id"]] += row["total_tokens"]
    return dict(rounds)


def first_usage_plan(lab, *, miss_intermediate=False):
    usage = ("usage-first-final", "usage-first-final")
    if not miss_intermediate:
        usage = ("usage-first", *usage)
    return [
        *opening(lab), *turn_steps(),
        *final_turn(lab, text="first accounting answer", usage=usage),
    ]


def second_usage_plan(lab, *, reopen=False, before_final=()):
    plan = [
        *history_steps(lab.workspace, turns=[[terminal_turn()]],
                       items={TURN_ID: [[final_item("first accounting answer")]]}),
        *turn_steps(turn_id=SECOND_TURN, label="usage-second-turn"),
        *before_final,
        *final_turn(lab, turn_id=SECOND_TURN, text="second accounting answer",
                    hints=[{"send": frame("usage-first-final", turn_id=TURN_ID)}],
                    usage=("usage-second", "usage-second"), prior_turns=([terminal_turn()],)),
    ]
    if reopen:
        return [*initialize_steps(), *resume_steps(lab.workspace, optional=True), *plan]
    return plan


def two_round_plan(lab, *, before_second_final=()):
    return [*first_usage_plan(lab), *second_usage_plan(lab, before_final=before_second_final)]


def complete_two_round_usage(lab, mcp, *, key="codex-usage"):
    receipt, args = begin_codex(mcp, lab, key=key, instruction="first accounting input")
    first = codex_answer(mcp, receipt, "first accounting answer")
    return first, complete_second_usage(mcp, first, key), args


def complete_second_usage(mcp, first, key):
    second = accepted(mcp.call("followup", task_id=first["task_id"],
                               request_key=key + "-followup", instruction="second accounting input"), "codex")
    return codex_answer(mcp, second, "second accounting answer", turn_id=SECOND_TURN)


def usage_frames(names, turn_id):
    return [frame(name, turn_id=turn_id) for name in names]


def assert_usage_originals(lab, report, row, expected_frames):
    assert len(row["source_refs"]) == len(expected_frames)
    frames = []
    for reference in row["source_refs"]:
        [source] = [source for source in report["sources"] if source.get("event_id") == reference["event_id"]]
        assert source["verified"] is True, source
        assert {key: source[key] for key in reference} == reference
        original = codex_original(lab, reference, bound_to={
            **ref(row), "thread_id": row["thread_id"], "native_turn_id": row["native_turn_id"],
            "direction": "in", "method": "thread/tokenUsage/updated",
        })
        frames.append(original["frame"])
    assert frames == expected_frames


def assert_replayed_usage_capture(lab, mcp, head, prior, incoming):
    [turn] = details(mcp, head["task_id"], "turns", turn_id=head["turn_id"])["turns"]
    original = incoming["params"]
    rows = codex_evidence_rows(lab, "task_id=? AND connection_id=? AND kind='native_record'",
                               (head["task_id"], turn["connection_id"]))
    [reference] = [
        {"event_id": row["event_id"], "byte_length": row["bytes"], "sha256": row["sha256"]}
        for row in rows if json.loads(row["payload"])["frame"] == incoming
    ]
    retained = codex_original(lab, reference, bound_to={
        "task_id": head["task_id"], "connection_id": turn["connection_id"],
        "thread_id": original["threadId"], "native_turn_id": original["turnId"],
        "direction": "in", "method": incoming["method"],
    })
    assert ref(retained) in ({"task_id": head["task_id"]}, ref(prior)), retained


def assert_two_round_ledger(lab, report, first, second, *, miss_intermediate=False):
    expected = {(row["task_id"], row["operation_id"], row["turn_id"]): tokens
                for row, tokens in ((first, FIRST_BILL), (second, SECOND_BILL))}
    assert settled_rounds(report) == expected, report
    assert report["totals"]["reported_settled_tokens"] == FIRST_BILL + SECOND_BILL
    assert report["pending"] == [], report
    original_names = ("usage-first-final",) if miss_intermediate else ("usage-first", "usage-first-final")
    snapshots = [
        usage_frames(original_names, TURN_ID),
        usage_frames(("usage-second",), SECOND_TURN),
    ]
    assert len(report["records"]) == len(snapshots), report
    baseline = dict.fromkeys(COUNTERS.values(), 0)
    for index, head in enumerate((first, second)):
        [row] = [row for row in report["records"] if ref(row) == ref(head)]
        native_frames = snapshots[index]
        native = native_frames[-1]["params"]
        assert row["provider"] == "codex" and row["source_kind"] == "codex-app-server"
        assert row["thread_id"] == native["threadId"] and row["native_scope"] == [native["threadId"]]
        assert row["native_turn_id"] == native["turnId"] and row["native_unit_key"] == [native["turnId"]]
        total = native["tokenUsage"]["total"]
        delta = {key: total[wire_key] - baseline[wire_key] for key, wire_key in COUNTERS.items()}
        assert row["token_components"] == delta, row
        assert_usage_originals(lab, report, row, native_frames)
        assert row.get("pricing", {}).get("cost_usd") is None
        baseline = total
    return expected


def import_caller(lab, *, caller=CALLER_ID):
    path = lab.directory / "caller-rollout.jsonl"
    stamp = "2026-11-21T00:00:00Z"
    value = {"input_tokens": 12, "output_tokens": 5, "total_tokens": 17}
    records = [
        {"timestamp": stamp, "type": "session_meta", "payload": {"id": caller}},
        {"timestamp": stamp, "type": "event_msg", "payload": {
            "type": "token_count", "info": {"total_token_usage": value},
        }},
    ]
    path.write_text("".join(json.dumps(row) + "\n" for row in records), encoding="utf-8")
    for _ in range(2):
        cli_body(lab, "usage", "import", "--state-dir", lab.root, "--codex-rollout", path)


@pytest.mark.parametrize("delivery", ["history", "continuous", "duplicate", "invalid-tail"])
def test_cc08_final_usage_requires_an_observed_boundary(lab, delivery):
    first, final = cc08_usage()
    text = "CC-08 offline accounting answer"
    opening_steps = [*opening(lab), *turn_steps()]
    if delivery == "history":
        lab.peers.plan("codex", [*opening_steps, {"send": first}, {"gate": "only-first-usage"}, {"exit": 0}])
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(
            lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(text)]]},
        )], connection=2)
    else:
        updates = [first, final]
        if delivery == "duplicate":
            updates.append(final)
        if delivery == "invalid-tail":
            final["params"]["tokenUsage"]["total"]["totalTokens"] += 1
        lab.peers.plan("codex", [*opening_steps, *final_turn(lab, text=text, hints=[
            {"send": update} for update in updates
        ])])
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    if delivery == "history":
        lab.peers.wait_gate("codex", "only-first-usage")
        eventually(lambda: report_codex(lab, receipt["task_id"])["records"],
                   lambda rows: bool(rows) and rows[0]["reported_settled_tokens"] == 19_963)
        lab.peers.release("codex", "only-first-usage")
    head = codex_answer(mcp, receipt, text)
    report = report_codex(lab, head["task_id"])
    [row] = report["records"]
    assert ref(row) == ref(head)
    if delivery in {"history", "invalid-tail"}:
        assert row["state"] == "partial" and row["total_tokens"] is None
        assert row["reported_settled_tokens"] == 19_963
        assert report["totals"]["total_tokens"] is None
        reason = ("usage_history_missing_final_snapshot" if delivery == "history"
                  else "usage_final_snapshot_unconfirmed")
        assert reason in row["unknown_limits"]
        assert_usage_originals(lab, report, row, [first])
    else:
        assert row["state"] == "settled" and row["total_tokens"] == 40_293
        assert row["reported_settled_tokens"] == report["totals"]["total_tokens"] == 40_293
        assert_usage_originals(lab, report, row, [first, final])
    assert mcp.close() == 0


def test_cc08_model_keeps_only_turn_scoped_evidence(lab):
    initial, later = "offline-original-model", "offline-resumed-model"
    first_plan = first_usage_plan(lab)
    resume_plan = second_usage_plan(lab, reopen=True)
    for plan, model in ((first_plan, initial), (resume_plan, later)):
        for step in plan:
            result = step.get("respond_to", step).get("send", {}).get("result", {})
            if "thread" in result:
                result["thread"]["model"] = model
                if "model" in result:
                    result["model"] = model
    lab.peers.plan("codex", first_plan)
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab, instruction="first accounting input")
    old = codex_answer(mcp, receipt, "first accounting answer")
    task = old["task_id"]
    assert details(mcp, task, "configuration")["effective_model"] == initial
    [before] = report_codex(lab, task)["records"]
    assert before["state"] == "settled" and before["total_tokens"] == FIRST_BILL
    assert before["model"] is None
    assert mcp.close() == 0

    lab.peers.plan("codex", resume_plan, connection=2)
    reopened = connect(lab, codex=True)
    receipt = accepted(reopened.call("followup", task_id=task, request_key="model-changed-followup",
                                     instruction="second accounting input", model=later), "codex")
    new = codex_answer(reopened, receipt, "second accounting answer", turn_id=SECOND_TURN)
    assert details(reopened, task, "configuration")["effective_model"] == later
    assert details(reopened, task, "configuration", turn_id=old["turn_id"])["effective_model"] == initial
    for _ in range(2):
        [retained, second] = report_codex(lab, task)["records"]
        assert retained == before
        assert ref(second) == ref(new) and second["state"] == "settled"
        assert second["total_tokens"] == SECOND_BILL and second["model"] is None
    assert reopened.close() == 0


@pytest.mark.parametrize("miss_intermediate", [False, True], ids=["all-updates", "missed-intermediate"])
def test_two_native_turns_use_cumulative_deltas_and_caller_rollout_stays_separate(lab, miss_intermediate):
    # C observed these two successive first-turn snapshots. Skipping the first
    # notification leaves the actual cumulative counter larger than the last call.
    lab.peers.plan("codex", first_usage_plan(lab, miss_intermediate=miss_intermediate))
    mcp = connect(lab, codex=True)
    receipt, args = begin_codex(mcp, lab, key="codex-usage", instruction="first accounting input")
    first = codex_answer(mcp, receipt, "first accounting answer")
    [before] = report_codex(lab, first["task_id"])["records"]
    assert before["total_tokens"] == FIRST_BILL
    assert mcp.close() == 0

    lab.peers.plan("codex", second_usage_plan(lab, reopen=True), connection=2)
    reopened = connect(lab, codex=True)
    replay = reopened.call("dispatch", **args)
    assert replay["replayed"] and replay["operation_id"] == first["operation_id"]
    second = complete_second_usage(reopened, first, "codex-usage")
    sent = [row["message"] for row in lab.peers.events("codex", connection=2) if row["event"] == "send"]
    replayed_snapshot = frame("usage-first-final", turn_id=TURN_ID)
    assert sent.count(replayed_snapshot) == 1, sent
    assert sent.index(replayed_snapshot) < next(index for index, msg in enumerate(sent)
                                               if msg.get("method") == "turn/completed")
    assert_replayed_usage_capture(lab, reopened, second, first, replayed_snapshot)
    report = report_codex(lab, first["task_id"])
    expected = assert_two_round_ledger(lab, report, first, second, miss_intermediate=miss_intermediate)
    [retained] = [row for row in report["records"] if ref(row) == ref(first)]
    assert retained == before
    assert reopened.close() == 0

    import_caller(lab)
    unfiltered = report_codex(lab)
    assert settled_rounds(unfiltered) == expected
    [caller] = [row for row in unfiltered["records"] if row["task_id"] is None]
    assert caller["native_scope"] == [CALLER_ID] and caller["total_tokens"] == 17
    assert caller["operation_id"] is caller["turn_id"] is None
    assert caller["source_kind"] == "codex-rollout"
    assert_two_round_ledger(lab, report_codex(lab, first["task_id"]), first, second,
                           miss_intermediate=miss_intermediate)


@pytest.mark.parametrize("bad_delta", ["missing-prior-frontier", "cumulative-regression", "cross-turn-unbound"])
def test_unattributable_cumulative_usage_is_not_billed_to_current_or_historical_turn(lab, bad_delta):
    first_usage = () if bad_delta == "missing-prior-frontier" else ("usage-first", "usage-first-final")
    one = "old accounting answer"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab, text=one, usage=first_usage)])
    mcp = connect(lab, codex=True)
    first, _ = begin_codex(mcp, lab)
    old = codex_answer(mcp, first, one)
    assert mcp.close() == 0
    snapshot = frame("usage-first" if bad_delta == "cumulative-regression" else "usage-second",
                     turn_id=TURN_ID if bad_delta == "cross-turn-unbound" else SECOND_TURN)
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace, optional=True), *turn_steps(turn_id=SECOND_TURN),
        *history_steps(lab.workspace, turns=[[terminal_turn()]],
                       items={TURN_ID: [[final_item(one)]]}),
        *final_turn(lab, turn_id=SECOND_TURN, text="new accounting answer", hints=[{"send": snapshot}]),
    ], connection=2)
    reopened = connect(lab, codex=True)
    second = accepted(reopened.call("followup", task_id=first["task_id"], request_key="ambiguous-counter",
                                    instruction="new accounting input"), "codex")
    new = codex_answer(reopened, second, "new accounting answer", turn_id=SECOND_TURN)
    result = report_codex(lab, first["task_id"])
    actual = settled_rounds(result)
    expected = {(old["task_id"], old["operation_id"], old["turn_id"]): FIRST_BILL} if first_usage else {}
    assert actual == expected, result
    assert result["totals"]["total_tokens"] is None, result
    [unattributed] = [row for row in result["records"] + result["pending"] if ref(row) == ref(new)]
    assert unattributed["total_tokens"] is None
    assert unattributed["thread_id"] == snapshot["params"]["threadId"]
    assert unattributed["native_turn_id"] == SECOND_TURN
    if bad_delta == "cross-turn-unbound":
        assert unattributed["state"] == "pending"
        assert unattributed["source_refs"] == []
        assert "no bound Codex token usage snapshot" in unattributed["unknown_limits"]
        sent = [row["message"] for row in lab.peers.events("codex", connection=2) if row["event"] == "send"]
        assert snapshot in sent
        assert_replayed_usage_capture(lab, reopened, new, old, snapshot)
    else:
        assert unattributed["state"] == "partial"
        reason = {
            "missing-prior-frontier": "usage_baseline_missing",
            "cumulative-regression": "usage_counter_regression",
        }[bad_delta]
        assert reason in unattributed["unknown_limits"], unattributed
        assert_usage_originals(lab, result, unattributed, [snapshot])
    assert reopened.close() == 0
