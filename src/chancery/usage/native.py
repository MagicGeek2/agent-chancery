"""Settlement frontiers for Kimi's main wire and DSH's session-v4 log."""

from collections import defaultdict, deque
from dataclasses import dataclass, field, replace

from .source import Line, Problem, Unit, as_dict, canonical, count, decode_rows, identity, sum_complete, text, token_text, utc


@dataclass
class NativeTurn:
    turn: int | str
    prompt: int | str | None
    start: Line
    text: str | None = None
    prompt_line: Line | None = None
    terminal: Line | None = None
    boundaries: list[Line] = field(default_factory=list)
    requests: list[Line] = field(default_factory=list)
    streams: list[dict] = field(default_factory=list)
    units: list[Unit] = field(default_factory=list)
    problems: list[Problem] = field(default_factory=list)
    complete: bool = False
    active_model: str | None = None

    def __post_init__(self):
        self.boundaries.append(self.start)

    def problem(self, reason, row, state="unknown"):
        self.problems.append(Problem(reason, row.number, state))

    def end(self, row, status, reason, *, model=None):
        self.terminal = row
        self.boundaries.append(row)
        self.active_model = model
        if status != "completed":
            self.problem(reason, row)
            self.problem(f"native terminal reason: {status if text(status) else 'missing or invalid'}", row)

    def stream(self, row, finish, status):
        complete = text(status) and status not in {"error", "aborted", "cancelled", "canceled"}
        self.streams.append({"line": row.number, "finish_reason": finish, "complete": complete})
        return complete

    def finish(self, missing):
        for condition, reason, row in missing:
            if condition:
                self.problem(reason, row)
        self.complete = not self.problems and bool(self.units)
        if self.complete:
            self.units[:] = [replace(unit, state="settled") for unit in self.units]


@dataclass
class NativeLog:
    session: int | str | None = None
    schema: int | str | None = None
    turns: list[NativeTurn] = field(default_factory=list)
    problems: list[Problem] = field(default_factory=list)
    first_invalid: Line | None = None
    rows: list[Line] = field(default_factory=list)

    def reject(self, row, reason):
        self.problems.append(Problem(reason, row.number, "failed"))
        self.first_invalid = row


class _InvalidRecord(ValueError):
    """A decoded row with an invalid identity or sequence."""


def _require(condition, row, reason):
    if not condition:
        raise _InvalidRecord(row, reason)


def _matches(fields, **expected):
    return all(key not in fields or type(fields[key]) is type(value) and fields[key] == value
               for key, value in expected.items())


def start_ids(kind, row):
    if kind == "kimi-wire":
        turn, prompt = row.get("turnId"), row.get("promptId")
        return (turn, prompt) if identity(turn) and identity(prompt) else None
    turn = as_dict(row.get("data")).get("turn")
    return (turn, None) if identity(turn) else None


_PARTS = ("uncached_input_tokens", "cache_read_tokens", "cache_write_tokens", "output_tokens")
_KIMI_COUNTS = ("inputOther", "inputCacheRead", "inputCacheCreation", "output")
_KIMI_END_IDS = {"prompt.completed": "promptId", "turn.ended": "turnId"}
_KIMI_EVENTS = {"usage.record", "llm.request", *_KIMI_END_IDS}
_KIMI_MISMATCH = "usage.record and step.end frontiers differ"


def _parts(counts, inputs, total):
    return dict(zip(_PARTS, counts), input_tokens=inputs, total_tokens=total)


def _counts(value, fields):
    return tuple(count(value.get(key)) for key in fields)


def _unit(turn, row, key, model, value, parts, state, reason=None, *, clock=None, **dimensions):
    if reason:
        turn.problem(reason, row, "conflict" if state == "conflict" else "unknown")
    clock_time = utc(clock.value.get("time")) if clock else None
    time_line = clock if clock_time else row
    native_time = time_line.value.get("time")
    basis = time_line.value["type"]
    if time_line is row and basis in _DSH_ATTEMPTS:
        basis = "assistant_settlement"
    dimensions.update(native_time_line=time_line.number, native_clock=native_time)
    return Unit(key, model if text(model) else None, clock_time or utc(native_time), basis, value, parts,
                state, (row,) if time_line is row else (row, time_line), (reason,) if reason else (),
                dimensions, turn.turn, turn.prompt)


def _kimi_unit(turn, row):
    value = as_dict(row.value.get("usage"))
    counts = _counts(value, _KIMI_COUNTS)
    total = sum_complete(counts)
    reason = "invalid Kimi usage components" if total is None else None
    return _unit(turn, row, (turn.turn, turn.prompt, row.number), row.value.get("model"), value,
                 _parts(counts, sum_complete(counts[:3]), total), "partial" if reason else "observed", reason)


def _finish_kimi(turn, steps):
    for index, unit in enumerate(turn.units):
        if unit.state == "partial":
            continue
        matches = steps.get(canonical(unit.raw_counts))
        if matches:
            turn.units[index] = replace(unit, lines=(*unit.lines, matches.popleft()))
        else:
            turn.problem(_KIMI_MISMATCH, unit.lines[0])
    anchor = turn.terminal or turn.start
    turn.finish((
        (any(steps.values()), _KIMI_MISMATCH, anchor),
        (turn.requests and len(turn.requests) != len(turn.units), "request/usage frontiers differ", anchor),
        (turn.terminal is None or anchor.value["type"] != "prompt.completed", "native prompt lacks terminal", anchor),
        (not turn.units, "Kimi turn has no usage.record settlement", anchor),
    ))


def _kimi(rows, prior_turns):
    log = NativeLog()
    turn = None
    seen_turns = {turn for turn, _ in prior_turns}
    seen_prompts = {prompt for _, prompt in prior_turns}
    steps = defaultdict(deque)
    try:
        for row in rows:
            fields = row.value
            kind = fields.get("type")
            _require(text(kind), row, "invalid Kimi native event type")
            if kind == "metadata":
                _require(row.number == 1, row, "Kimi metadata occurs after the source start")
                log.schema = fields.get("protocol_version")
                continue
            _require(_matches(fields, agentId="main"), row, "Kimi source is not the main agent wire")
            if kind == "turn.prompt":
                ids = start_ids("kimi-wire", fields)
                _require(ids is not None, row, "invalid Kimi turn.prompt identity")
                turn_id, prompt_id = ids
                _require(turn_id not in seen_turns and prompt_id not in seen_prompts,
                         row, "repeated Kimi turn or prompt identity")
                if turn is not None:
                    _finish_kimi(turn, steps)
                seen_turns.add(turn_id)
                seen_prompts.add(prompt_id)
                turn = NativeTurn(turn_id, prompt_id, row, token_text(fields.get("input")))
                if turn.text is None:
                    turn.problem("Kimi turn.prompt lacks verifiable text", row)
                log.turns.append(turn)
                steps = defaultdict(deque)
                continue
            event = fields.get("event") if kind == "context.append_loop_event" else {}
            _require(isinstance(event, dict), row, "invalid Kimi loop event")
            step_end = event.get("type") == "step.end"
            if kind not in _KIMI_EVENTS and not step_end:
                continue
            required = _KIMI_END_IDS.get(kind)
            if (turn is None or required is not None and required not in fields
                    or not _matches(fields, turnId=turn.turn, promptId=turn.prompt)
                    or not _matches(event, promptId=turn.prompt)
                    # Earlier wire formats printed the integer turn ID as decimal text in loop diagnostics.
                    or not (_matches(event, turnId=turn.turn)
                            or step_end and type(turn.turn) is int and event.get("turnId") == str(turn.turn))):
                raise _InvalidRecord(row, f"Kimi {kind} does not match the active turn and prompt")
            if kind == "usage.record":
                turn.units.append(_kimi_unit(turn, row))
            elif kind == "llm.request":
                turn.requests.append(row)
            elif step_end:
                turn.boundaries.append(row)
                finish = event.get("finishReason")
                turn.stream(row, finish, finish)
                usage = as_dict(event.get("usage"))
                if None not in _counts(usage, _KIMI_COUNTS):
                    steps[canonical(usage)].append(row)
                else:
                    turn.problem("invalid Kimi step.end usage", row)
            else:
                if turn.terminal is not None and (kind == "turn.ended" or turn.terminal.value["type"] == kind):
                    raise _InvalidRecord(row, "repeated or out-of-order Kimi terminal")
                turn.end(row, fields.get("reason"), "native prompt did not complete normally")
    except _InvalidRecord as exc:
        log.reject(*exc.args)
    if turn is not None:
        _finish_kimi(turn, steps)
    return log


_DSH_ATTEMPTS = {"assistant/message", "assistant/attempt"}
_DSH_STEPS = _DSH_ATTEMPTS | {"step/start", "step/end", "llm/retry-started"}
_DSH_TURN_EVENTS = _DSH_STEPS | {"turn/end", "user/message"}
_DSH_COUNTS = ("inputTokens", "cacheReadTokens", "cacheWriteTokens", "outputTokens", "totalTokens", "reasoningTokens")


def _dsh_stream(data):
    stream = data.get("stream")
    if not isinstance(stream, list) or any(not isinstance(item, dict) for item in stream):
        return None, None, "DSH assistant stream must be an object list"
    chunks = [item.get("chunk") for item in stream if item.get("type") == "chunk"]
    if any(not isinstance(chunk, dict) for chunk in chunks):
        return None, None, "invalid DSH stream chunk"
    value = next((chunk.get("usage") for chunk in reversed(chunks) if chunk.get("type") == "usage"), None)
    finishes = [chunk.get("reason") for chunk in chunks if chunk.get("type") == "finish"]
    problem = "DSH attempt has multiple finish records" if len(finishes) > 1 else None
    return value, finishes[-1] if finishes else None, problem


def _dsh_parts(value):
    counts = _counts(value, _DSH_COUNTS)
    uncached, _, _, output, total, reasoning = counts
    known = sum(number for number in counts[:4] if number is not None)
    if output is None and reasoning is not None:
        known += reasoning
    all_parts = None not in counts[:4]
    if total is not None and (total < known or all_parts and total != known):
        return {}, "DSH total contradicts components", "conflict"
    if reasoning is not None and output is not None and reasoning > output:
        return {}, "DSH reasoning exceeds output", "conflict"
    if total is None and all_parts:
        total = known
    inputs = total - output if total is not None and output is not None else None
    parts = _parts(counts[:4], inputs, total) | {"reasoning_output_tokens": reasoning}
    if uncached is None or output is None:
        return parts, "invalid DSH usage components", "partial"
    if any(value.get(key) is not None and number is None for key, number in zip(_DSH_COUNTS, counts)):
        return parts, "invalid optional DSH usage component", "partial"
    if total is None:
        return parts, "DSH total cannot be determined from the recorded components", "partial"
    return parts, None, "observed"


def _dsh_attempt(turn, row, clock_line, active_model, attempt):
    kind, data = row.value["type"], row.value["data"]
    value, finish, stream_problem = _dsh_stream(data)
    parts, reason, state = _dsh_parts(as_dict(value))
    if (kind == "assistant/message" and (value is not None or stream_problem is None)
            and canonical(data.get("usage")) != canonical(value)):
        parts, reason, state = {}, "DSH data.usage differs from final stream usage", "conflict"
    elif stream_problem:
        reason = stream_problem
        if state != "conflict":
            state = "partial"
    elif value is None:
        reason = "DSH attempt has missing usage"
    source = as_dict(as_dict(data.get("message")).get("source"))
    unit = _unit(turn, row, (turn.turn, data["step"], attempt), source.get("model", active_model), as_dict(value),
                 parts, state, reason, clock=clock_line, billing_method="api_equivalent", route="standard")
    finish_kind = as_dict(finish).get("kind")
    if not turn.stream(row, finish, finish_kind):
        category = finish_kind if text(finish_kind) else "missing or invalid finish"
        turn.problem(f"model attempt has incomplete settlement: {category}", row)
    if data.get("interrupted") is True:
        turn.problem("native model attempt was interrupted", row)
    return unit


def dsh_session(header):
    session, version = header.get("id"), header.get("version")
    if header.get("type") == "session" and type(version) is int and version == 4 and identity(session):
        return session
    return None


@dataclass
class _DshFrontier:
    starts: set = field(default_factory=set)
    ends: set = field(default_factory=set)
    clocks: dict = field(default_factory=dict)
    attempts: dict = field(default_factory=dict)

    def add_attempt(self, turn, unit):
        prior = self.attempts.get(unit.key)
        if prior is not None:
            lines = tuple({line.number: line for line in (*prior.lines, *unit.lines)}.values())
            if canonical(prior.raw_counts) != canonical(unit.raw_counts):
                reason = "DSH same attempt has conflicting stream usage"
                turn.problem(reason, unit.lines[0], "conflict")
                unit = replace(prior, parts={}, state="conflict", reasons=(reason,))
            unit = replace(unit if unit.state == "conflict" else prior, lines=lines)
        self.attempts[unit.key] = unit

    def finish(self, turn):
        turn.units.extend(self.attempts.values())
        anchor = turn.terminal or turn.start
        attempts = {unit.key[1] for unit in turn.units}
        turn.finish((
            (self.starts != self.ends or self.starts != attempts, "step and attempt frontiers differ", anchor),
            (turn.terminal is None, "native turn frontier is incomplete", turn.start),
            (turn.text is None, "DSH turn lacks one verifiable native user message", turn.prompt_line or turn.start),
            (not turn.units, "DSH turn has no assistant settlement", anchor),
        ))


def _dsh(rows, active_model, session, prior_turns):
    log = NativeLog(session=session, schema=4)
    turn = None
    seen_turns = {turn for turn, _ in prior_turns}
    try:
        for index, row in enumerate(rows):
            fields = row.value
            kind, data = fields.get("type"), fields.get("data")
            if row.number == 1:
                log.session = dsh_session(fields)
                _require(log.session is not None, row, "invalid or missing DSH session-v4 header")
                continue
            _require(index or session is not None or kind == "turn/start", row, "DSH suffix does not begin at a turn boundary")
            seq = fields.get("seq")
            _require(type(seq) is int and seq == row.number - 2, row, "DSH native event sequence missing or discontinuous")
            _require(text(kind) and kind != "session" and isinstance(data, dict), row, "invalid DSH native event type or data")
            _require(log.session is None or _matches(data, sessionId=log.session) and _matches(fields, sessionId=log.session),
                     row, f"DSH {kind} reports a different native session")
            if kind == "turn/start":
                ids = start_ids("dsh-v4", fields)
                if ids is None or ids[0] in seen_turns or turn is not None and turn.terminal is None:
                    raise _InvalidRecord(row, "invalid, repeated, or overlapping DSH turn/start identity")
                if turn is not None:
                    frontier.finish(turn)
                seen_turns.add(ids[0])
                turn = NativeTurn(*ids, row)
                log.turns.append(turn)
                frontier = _DshFrontier()
            elif kind in _DSH_TURN_EVENTS and (turn is None or turn.terminal is not None or not _matches(data, turn=turn.turn)):
                raise _InvalidRecord(row, f"DSH {kind} does not match the active turn")
            elif kind == "user/message":
                source_kind = as_dict(data.get("source")).get("kind")
                if not text(source_kind):
                    turn.problem("DSH user/message.source must have a string kind", row)
                elif source_kind == "user":
                    turn.boundaries.append(row)
                    turn.text = token_text(data.get("content")) if turn.prompt_line is None else None
                    turn.prompt_line = row
            elif kind == "turn/end":
                _require("turn" in data, row, "DSH turn/end lacks its original turn identity")
                turn.end(row, as_dict(data.get("reason")).get("kind"), "native turn did not complete normally", model=active_model)
            elif kind in _DSH_STEPS:
                step = data.get("step")
                _require(identity(step), row, f"invalid DSH {kind}.step identity")
                if kind in _DSH_ATTEMPTS:
                    attempt = data.get("attemptId", data.get("attempt"))
                    _require(attempt is None or identity(attempt), row, f"invalid DSH {kind} attempt identity")
                    if type(attempt) is int:
                        attempt = ("attempt", attempt)
                    turn.requests.append(row)
                    frontier.add_attempt(turn, _dsh_attempt(turn, row, frontier.clocks.get(step), active_model,
                                                           row.number if attempt is None else attempt))
                else:
                    turn.boundaries.append(row)
                    if kind == "step/end":
                        frontier.ends.add(step)
                    else:
                        frontier.clocks[step] = row
                        if kind == "step/start":
                            frontier.starts.add(step)
            elif kind in {"model/selection", "request/header"}:
                config = data if kind == "model/selection" else as_dict(as_dict(data.get("header")).get("config"))
                if "model" in config:
                    active_model = config["model"] if text(config["model"]) else None
    except _InvalidRecord as exc:
        log.reject(*exc.args)
    if turn is not None:
        frontier.finish(turn)
    return log


def parse_native(kind, rows, *, active_model=None, session=None, prior_turns=()):
    """Parse verified line boundaries, stopping before any broken identity or sequence."""
    if kind == "kimi-wire":
        return _kimi(rows, prior_turns)
    if kind == "dsh-v4":
        return _dsh(rows, active_model, session, prior_turns)
    raise ValueError(f"unsupported native usage log: {kind}")


def scan_native(kind, raw, *, offset=0, number=1, active_model=None, session=None, parser=parse_native):
    """Decode and check a prefix, preserving the first unsafe byte position."""
    rows, decode_issue = decode_rows(raw, offset=offset, number=number)
    log = parser(kind, rows, active_model=active_model, session=session)
    log.rows = rows if log.first_invalid is None else rows[:log.first_invalid.number - number]
    through = log.rows[-1].end if log.rows else offset
    problems = log.problems or ([decode_issue] if decode_issue else [])
    return log, through, problems
