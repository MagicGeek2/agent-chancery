import json
from pathlib import Path

import pytest

from chancery.usage.native import parse_native, scan_native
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
    assert turn.complete
    assert [stream["complete"] for stream in turn.streams] == [False, True, True]
    first, retry, second = turn.units
    assert [unit.key for unit in turn.units] == [(1, 1, "attempt-a"), (1, 1, "attempt-b"), (1, 2, 11)]
    assert [unit.parts["output_tokens"] for unit in turn.units] == [9, 9, 9]
    assert [unit.time_basis for unit in turn.units] == ["step/start", "llm/retry-started", "step/start"]
    assert first.dimensions["native_clock"] == rows[4]["time"]
    assert retry.dimensions["native_time_line"] == 7
    assert second.model == "deepseek-flash" and second.parts["reasoning_output_tokens"] == 1
    assert second.dimensions["billing_method"] == "api_equivalent"


@pytest.mark.parametrize(("value", "change", "parts"), [
    ({"inputTokens": 364, "outputTokens": 9}, None, (364, 9, 373)),
    ({"inputTokens": 364, "outputTokens": 9, "totalTokens": 5621}, None, (5612, 9, 5621)),
    (dict(DSH_USAGE, totalTokens=5620), None, (5611, 9, 5620)),
    (DSH_USAGE, dict(DSH_USAGE, outputTokens=10), (5611, 10, 5621)),
    (None, None, (1, 0, 1)),
])
def test_dsh_reports_readable_usage_with_the_message_as_primary(value, change, parts):
    attempt = dsh_attempt(value)
    if change is not None:
        attempt[1]["usage"] = change
    log = parse("dsh-v4", source(dsh_turn(dsh_step("step/start"), attempt, dsh_step("step/end"))))
    turn, = log.turns
    unit, = turn.units
    assert unit.state == "settled"
    assert tuple(unit.parts.get(key) for key in ("input_tokens", "output_tokens", "total_tokens")) == parts
    assert turn.complete


def test_dsh_turn_with_no_usable_counts_has_no_usage_unit():
    rows = dsh_turn(dsh_step("assistant/message", usage={"totalTokens": -1}, stream=[]))
    [turn] = parse("dsh-v4", source(rows)).turns
    assert turn.units == [] and not turn.complete


def test_dsh_suffix_uses_absolute_lines_and_verified_model():
    raw = source(dsh_turn(dsh_step("step/start"), dsh_attempt(), dsh_step("step/end")))
    rows, error = decode_rows(raw)
    assert error is None
    suffix = parse_native("dsh-v4", rows[2:], active_model="deepseek-flash")
    turn, = suffix.turns
    assert suffix.session is None and suffix.schema is None
    assert turn.complete and turn.units[0].key == (1, 1, 6)
    assert turn.units[0].model == "deepseek-flash"
    assert suffix.first_invalid is None
    assert parse_native("dsh-v4", rows[4:]).turns == []


@pytest.mark.parametrize("version", (4, 17, None))
def test_dsh_reads_compatible_session_records_with_any_header_version(version):
    rows = dsh_turn(dsh_step("step/start"), dsh_attempt(), dsh_step("step/end"))
    rows[0].pop("version")
    if version is not None:
        rows[0]["version"] = version
    log = parse("dsh-v4", source(rows))
    turn, = log.turns
    assert log.schema == version and log.session == rows[0]["id"]
    assert turn.complete and turn.units[0].parts["total_tokens"] == 5621


@pytest.mark.parametrize("defect", ("ends-first", "repeated-start", "repeated-end", "overlap", "missing-retry-attempt"))
def test_dsh_step_order_does_not_hide_readable_usage(defect):
    start, end, attempt = dsh_step("step/start"), dsh_step("step/end"), dsh_attempt()
    events = {
        "ends-first": (end, start, attempt),
        "repeated-start": (start, start, attempt, end),
        "repeated-end": (start, attempt, end, end),
        "overlap": (start, dsh_step("step/start", 2), attempt, end, dsh_attempt(step=2), dsh_step("step/end", 2)),
        "missing-retry-attempt": (start, attempt, dsh_step("llm/retry-started"), end),
    }[defect]
    records = dsh_turn(*events)
    records[0]["version"] = 17
    [turn] = parse("dsh-v4", source(records)).turns
    assert turn.complete
    assert [unit.parts["total_tokens"] for unit in turn.units] == [5621] * (2 if defect == "overlap" else 1)


@pytest.mark.parametrize("location", ("step-event", "stream-chunk", "stream-wrapper", "extra-total"))
def test_dsh_uses_recognized_counts_alongside_unrecognized_fields(location):
    kind, data = dsh_attempt()
    end = dsh_step("step/end")
    if location == "step-event":
        end[1]["usage"] = DSH_USAGE
    elif location == "stream-chunk":
        data["stream"].append({"type": "chunk", "chunk": {"type": "settlement", "usage": DSH_USAGE}})
    elif location == "stream-wrapper":
        data["stream"].append({"type": "settlement", "chunk": {"type": "usage", "usage": DSH_USAGE}})
    else:
        data["stream"][1]["chunk"]["totalTokens"] = 5622
    [turn] = parse("dsh-v4", source(dsh_turn(dsh_step("step/start"), (kind, data), end))).turns
    assert turn.complete
    assert turn.units[0].parts["total_tokens"] == 5621


def test_dsh_known_tool_events_and_packed_content_keep_valid_steps_complete():
    first = dsh_attempt()
    first[1]["stream"].insert(0, {"type": "text-chunks", "time0": 1, "index": 0, "dt": [0], "texts": ["fixture"]})
    rows = dsh_turn(dsh_step("step/start"), first, dsh_step("tool/call", callId="fixture-call"),
                    dsh_step("approval/decided", id="fixture-approval", outcome="once"),
                    dsh_step("tool/result", message={}), dsh_step("step/end"))
    [turn] = parse("dsh-v4", source(rows)).turns
    assert turn.complete and turn.units[0].parts["total_tokens"] == 5621


@pytest.mark.parametrize(("field", "value"), [("seq", 99), ("seq", True), ("turn", True), ("step", False)])
def test_dsh_ignores_sequence_gaps_without_borrowing_usage_from_wrong_identities(field, value):
    attempt = dsh_attempt()
    rows = dsh_turn(dsh_step("step/start"), attempt, dsh_step("step/end"))
    rows[0]["version"] = 17
    if field == "seq":
        rows[5][field] = value
    else:
        rows[5]["data"][field] = value
    log = parse("dsh-v4", source(rows))
    turn, = log.turns
    assert log.first_invalid is None and turn.terminal is not None
    assert [unit.parts["total_tokens"] for unit in turn.units] == ([5621] if field == "seq" else [])


def test_dsh_reads_valid_json_lines_after_a_damaged_record():
    rows = dsh_turn(dsh_attempt())
    raw = source(rows[:4]) + b"malformed native record\n" + source(rows[4:])
    log, through, issues = scan_native("dsh-v4", raw)
    [turn] = log.turns
    [unit] = turn.units
    assert unit.parts["total_tokens"] == 5621 and through == len(raw) and not issues
    assert unit.lines[0].number == 6


def test_dsh_does_not_assign_an_unscoped_late_attempt_to_the_finished_turn():
    rows = dsh_turn(dsh_attempt())
    kind, data = dsh_attempt(native_id="unbound-attempt")
    data.pop("turn")
    rows.append({"type": kind, "seq": len(rows) - 1, "data": data})
    [turn] = parse("dsh-v4", source(rows)).turns
    assert [unit.parts["total_tokens"] for unit in turn.units] == [5621]


@pytest.mark.parametrize("key", ("attempt", "message"))
def test_dsh_counts_a_repeated_native_attempt_once(key):
    first = dsh_attempt(native_id="original" if key == "attempt" else None)
    copy = dsh_attempt(dict(DSH_USAGE, totalTokens=5622), native_id="original" if key == "attempt" else None)
    if key == "message":
        first[1]["message"] = copy[1]["message"] = {"id": "same-message"}
    [turn] = parse("dsh-v4", source(dsh_turn(first, copy))).turns
    assert [unit.parts["total_tokens"] for unit in turn.units] == [5621]
