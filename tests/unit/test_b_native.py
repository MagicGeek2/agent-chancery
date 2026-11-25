import json
from pathlib import Path

import pytest

from chancery.usage.native import parse_native
from chancery.usage.source import decode_rows, decoded


FIXTURES = Path(__file__).parents[1] / "fixtures" / "usage"
KIMI_USAGE = {"inputOther": 19321, "inputCacheRead": 6656, "inputCacheCreation": 0, "output": 68}
DSH_USAGE = {"inputTokens": 364, "outputTokens": 9, "cacheReadTokens": 5248, "cacheWriteTokens": 0,
             "totalTokens": 5621, "reasoningTokens": 1}


def source(rows):
    return b"".join(json.dumps(row).encode() + b"\n" for row in rows)


def parse(kind, data):
    rows, problem = decode_rows(data)
    assert problem is None
    return parse_native(kind, rows)


@pytest.mark.parametrize(("kind", "name", "totals", "positions"), [
    ("kimi-wire", "kimi-followup.wire.jsonl", [26045, 26128], [5, 11]),
    ("dsh-v4", "dsh-followup.session.v4.jsonl.zstd", [5621, 5662], [18, 27]),
])
def test_recorded_settlements(kind, name, totals, positions):
    raw = decoded((FIXTURES / name).read_bytes(), name)
    log = parse(kind, raw)
    assert log.problems == []
    assert [turn.text for turn in log.turns] == ["Fixture usage round one.", "Fixture usage round two."]
    assert all(turn.complete and not turn.problems for turn in log.turns)
    assert [turn.units[0].parts["total_tokens"] for turn in log.turns] == totals
    assert [turn.units[0].key[-1] for turn in log.turns] == positions
    for turn, line in zip(log.turns, positions):
        unit, = turn.units
        assert unit.state == "settled"
        assert unit.lines[0].number == line
        assert unit.lines[0].raw == raw[unit.lines[0].offset:unit.lines[0].end]


def kimi(*events):
    row = {"type": "turn.prompt", "turnId": 1, "promptId": "1", "input": "exact\nprompt "}
    return parse("kimi-wire", source([row, *events]))


def kimi_usage(value=KIMI_USAGE):
    return {"type": "usage.record", "turnId": 1, "promptId": "1", "usage": value}


def kimi_step(value=KIMI_USAGE):
    return {"type": "context.append_loop_event", "event": {"type": "step.end", "finishReason": "stop", "usage": value}}


def test_kimi_multiset_and_late_completion_preserve_settlement_identity():
    more = dict(KIMI_USAGE, output=69)
    events = [{"type": "llm.request"}, kimi_usage(), {"type": "llm.request"}, kimi_usage(more),
              kimi_step(more), kimi_step()]
    early, = kimi(*events).turns
    late, = kimi(*events, {"type": "prompt.completed", "promptId": "1", "reason": "completed"}).turns
    assert not early.complete and late.complete
    assert early.text == late.text == "exact\nprompt "
    assert [unit.key for unit in early.units] == [unit.key for unit in late.units]
    assert [unit.state for unit in early.units] == ["observed", "observed"]
    assert [unit.state for unit in late.units] == ["settled", "settled"]
    assert [[line.number for line in unit.lines] for unit in late.units] == [[3, 7], [5, 6]]


def test_kimi_failed_or_unverified_prompt_leaves_observed_subtotal():
    finished = {"type": "prompt.completed", "promptId": "1", "reason": "completed"}
    failed = {"type": "turn.ended", "turnId": 1, "reason": "failed"}
    log = kimi(kimi_usage(), kimi_step(), failed, finished)
    turn, = log.turns
    assert not turn.complete and turn.units[0].parts["total_tokens"] == 26045
    assert any(problem.reason == "native prompt did not complete normally" for problem in turn.problems)
    wrong = dict(finished, promptId=1)
    log = kimi(kimi_usage(), kimi_step(), wrong, finished)
    turn, = log.turns
    assert log.first_invalid.value == wrong
    assert turn.terminal is None and not turn.complete


def test_kimi_legacy_loop_diagnostic_spelling_keeps_typed_turn_identity():
    step = kimi_step()
    step["event"]["turnId"] = "1"
    finish = {"type": "prompt.completed", "promptId": "1", "reason": "completed"}
    log = kimi(kimi_usage(), step, finish)
    assert log.turns[0].complete and log.turns[0].units[0].key == (1, "1", 2)
    step["turnId"] = "1"
    assert kimi(kimi_usage(), step, finish).first_invalid.number == 3


def dsh_rows(*events):
    return [{"type": "session", "version": 4, "id": "fixture-session", "cwd": "<WORKSPACE>"}, *[
        {"type": kind, "seq": seq, "time": 1794531600000 + seq * 1000, "data": data}
        for seq, (kind, data) in enumerate(events)
    ]]


def dsh_step(kind, step=1, **data):
    return kind, {"turn": 1, "step": step, **data}


def dsh_attempt(value=DSH_USAGE, *, step=1, finish="stop", native_id=None, kind="assistant/message"):
    stream = [{"type": "chunk", "chunk": {"type": "usage", "usage": {"inputTokens": 1, "outputTokens": 0}}},
              {"type": "chunk", "chunk": {"type": "usage", "usage": value}},
              {"type": "chunk", "chunk": {"type": "finish", "reason": {"kind": finish}}}]
    data = {"stream": stream}
    if kind == "assistant/message":
        data["usage"] = value
    if native_id is not None:
        data["attemptId"] = native_id
    return dsh_step(kind, step, **data)


def dsh_turn(*events, reason="completed"):
    return dsh_rows(("model/selection", {"model": "deepseek-flash"}), ("turn/start", {"turn": 1}),
                    ("user/message", {"source": {"kind": "user"}, "content": [{"type": "text", "text": "prompt"}]}),
                    *events, ("turn/end", {"turn": 1, "reason": {"kind": reason}}))


def test_dsh_retry_clocks_use_each_attempt_start_and_only_last_usage():
    rows = dsh_turn(dsh_step("step/start"), dsh_attempt(finish="error", native_id="attempt-a", kind="assistant/attempt"),
                    dsh_step("llm/retry-started"), dsh_attempt(native_id="attempt-b"), dsh_step("step/end"),
                    dsh_step("step/start", 2), dsh_attempt(step=2), dsh_step("step/end", 2))
    log = parse("dsh-v4", source(rows))
    turn, = log.turns
    assert not turn.complete
    assert [stream["complete"] for stream in turn.streams] == [False, True, True]
    first, retry, second = turn.units
    assert [unit.key for unit in turn.units] == [(1, 1, "attempt-a"), (1, 1, "attempt-b"), (1, 2, 11)]
    assert [unit.parts["output_tokens"] for unit in turn.units] == [9, 9, 9]
    assert [unit.time_basis for unit in turn.units] == ["step/start", "llm/retry-started", "step/start"]
    assert first.dimensions["native_clock"] == rows[4]["time"]
    assert retry.dimensions["native_time_line"] == 7
    assert second.model == "deepseek-flash" and second.parts["reasoning_output_tokens"] == 1
    assert second.dimensions["billing_method"] == "api_equivalent"


@pytest.mark.parametrize(("value", "change", "state", "parts"), [
    ({"inputTokens": 364, "outputTokens": 9}, None, "partial", (None, 9, None)),
    ({"inputTokens": 364, "outputTokens": 9, "totalTokens": 5621}, None, "settled", (5612, 9, 5621)),
    (dict(DSH_USAGE, totalTokens=5620), None, "conflict", (None, None, None)),
    (DSH_USAGE, dict(DSH_USAGE, outputTokens=10), "conflict", (None, None, None)),
    (None, None, "partial", (None, None, None)),
])
def test_dsh_usage_proof_and_conflicts(value, change, state, parts):
    attempt = dsh_attempt(value)
    if change is not None:
        attempt[1]["usage"] = change
    log = parse("dsh-v4", source(dsh_turn(dsh_step("step/start"), attempt, dsh_step("step/end"))))
    turn, = log.turns
    unit, = turn.units
    assert unit.state == state
    assert tuple(unit.parts.get(key) for key in ("input_tokens", "output_tokens", "total_tokens")) == parts
    assert turn.complete == (state == "settled")
    if state == "conflict":
        assert unit.lines[0].value["data"]["usage"] == (change or value)
        assert turn.problems[0].state == "conflict"


def test_dsh_suffix_uses_absolute_lines_and_verified_model():
    raw = source(dsh_turn(dsh_step("step/start"), dsh_attempt(), dsh_step("step/end")))
    rows, error = decode_rows(raw)
    assert error is None
    suffix = parse_native("dsh-v4", rows[2:], active_model="deepseek-flash")
    turn, = suffix.turns
    assert suffix.session is None and suffix.schema == 4
    assert turn.complete and turn.units[0].key == (1, 1, 6)
    assert turn.units[0].model == "deepseek-flash"
    assert suffix.first_invalid is None
    assert parse_native("dsh-v4", rows[4:]).first_invalid == rows[4]


@pytest.mark.parametrize(("field", "value"), [("seq", 99), ("seq", True), ("turn", True), ("step", False)])
def test_dsh_never_crosses_a_gap_or_mistyped_identity(field, value):
    attempt = dsh_attempt()
    rows = dsh_turn(dsh_step("step/start"), attempt, dsh_step("step/end"))
    if field == "seq":
        rows[5][field] = value
    else:
        rows[5]["data"][field] = value
    log = parse("dsh-v4", source(rows))
    turn, = log.turns
    assert log.first_invalid.number == 6
    assert log.problems[0].line == 6
    assert not turn.units and turn.terminal is None and not turn.complete
