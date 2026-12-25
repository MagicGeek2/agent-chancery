"""Native ACP settlement from Kimi wire, DSH logs and agy prompt results."""

from collections import defaultdict, deque
from dataclasses import dataclass, field, replace
import re

from .normalization import native_dimensions
from .source import (Line, Problem, Unit, as_dict, canonical, count, decode_rows, identity, sum_complete,
                     text, token_text, utc)


@dataclass(frozen=True)
class ExecutionStep:
    reference: str
    fields: dict[str, tuple[str, Line, str]]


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
    execution_steps: list[ExecutionStep] = field(default_factory=list)
    reply_model: tuple[str, Line, str] | None = None
    synthetic_notify: bool = False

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


def agy_prompt_usage(result):
    """Keep reported counters as-is, including when the native total is absent."""
    value = as_dict(result.get("usage"))
    parts = {
        "total_tokens": count(value.get("totalTokens")),
        "input_tokens": count(value.get("inputTokens")),
        "output_tokens": count(value.get("outputTokens")),
        "cache_read_tokens": count(value.get("cachedReadTokens")),
        "cache_write_tokens": count(value.get("cachedWriteTokens")),
        "reasoning_output_tokens": count(value.get("thoughtTokens")),
        "uncached_input_tokens": None,
    }
    return parts if any(amount is not None for amount in parts.values()) else None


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
                 _parts(counts, sum_complete(counts[:3]), total), "partial" if reason else "observed", reason,
                 **native_dimensions(row.value))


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


def _kimi_execution(turn, row):
    reply = as_dict(row.value.get("replyModel"))
    if text(model := reply.get("model")):
        turn.reply_model = (model, row, "kimi_wire.turn.ended.replyModel")
    steps = row.value.get("modelSteps")
    if not isinstance(steps, list):
        return
    for entry in steps:
        if not isinstance(entry, dict) or not identity(step := entry.get("step")):
            continue
        fields = {}
        if text(model := entry.get("model")):
            fields["model"] = (model, row, "kimi_wire.turn.ended.modelSteps")
        if text(effort := entry.get("thinkingEffort")):
            fields["reasoning_effort"] = (effort, row, "kimi_wire.turn.ended.modelSteps")
        if fields:
            reference = f"{step}:{entry.get('requestId', row.number)}"
            turn.execution_steps.append(ExecutionStep(reference, fields))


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
                synthetic_notify = (
                    fields.get("trigger") == "notify"
                    and as_dict(fields.get("origin")).get("kind") == "task"
                )
                turn = NativeTurn(
                    turn_id, prompt_id, row, token_text(fields.get("input")),
                    synthetic_notify=synthetic_notify,
                )
                if turn.text is None and not synthetic_notify:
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
                if kind == "turn.ended":
                    _kimi_execution(turn, row)
    except _InvalidRecord as exc:
        log.reject(*exc.args)
    if turn is not None:
        _finish_kimi(turn, steps)
    return log


_DSH_ATTEMPTS = {"assistant/message", "assistant/attempt"}
_DSH_CLOCKS = {"step/start", "llm/retry-started"}
_DSH_TURN_EVENTS = _DSH_ATTEMPTS | _DSH_CLOCKS | {"user/message", "turn/end"}
_DSH_COUNTS = ("inputTokens", "cacheReadTokens", "cacheWriteTokens", "outputTokens", "totalTokens", "reasoningTokens")
_DSH_LOG_NAME = re.compile(r"session(?:\.v[^/]+)?\.jsonl(?:\.zstd?)?")


def dsh_log_name(name):
    return _DSH_LOG_NAME.fullmatch(name) is not None


def dsh_session(header):
    session = header.get("id")
    if header.get("type") == "session" and identity(session):
        return session
    return None


def dsh_reads_earlier_turn(log):
    """A recognized settlement outside the suffix's turns needs the earlier binding."""
    turns = {turn.turn for turn in log.turns}
    for row in log.rows:
        kind = row.value.get("type")
        if not text(kind) or kind not in _DSH_ATTEMPTS:
            continue
        turn = as_dict(row.value.get("data")).get("turn", row.value.get("turn"))
        if identity(turn) and turn not in turns:
            return True
    return False


def _dsh_parts(value):
    counts = _counts(value, _DSH_COUNTS)
    _, _, _, output, total, reasoning = counts
    if all(number is None for number in counts):
        return {}
    if total is None:
        total = sum(number for number in counts[:4] if number is not None)
        if output is None and reasoning is not None:
            total += reasoning
    inputs = total - output if output is not None and total >= output else sum_complete(counts[:3])
    return _parts(counts[:4], inputs, total) | {"reasoning_output_tokens": reasoning}


def _dsh_attempt(turn, row, clock, active_model, key, version):
    data = row.value["data"]
    message = as_dict(data.get("message"))
    stream = data.get("stream")
    chunks = [as_dict(item.get("chunk")) for item in stream
              if isinstance(item, dict) and item.get("type") == "chunk"] if isinstance(stream, list) else []
    value = as_dict(data.get("usage"))
    parts = _dsh_parts(value)
    if not parts:
        for chunk in reversed(chunks):
            if chunk.get("type") == "usage":
                value = as_dict(chunk.get("usage"))
                parts = _dsh_parts(value)
                if parts:
                    break
    finish = next((chunk.get("reason") for chunk in reversed(chunks) if chunk.get("type") == "finish"), None)
    status = as_dict(finish).get("kind")
    turn.stream(row, finish, status)
    if isinstance(status, str) and status in {"error", "aborted", "cancelled", "canceled"}:
        turn.problem(f"model attempt ended with {status}", row)
    if data.get("interrupted") is True:
        turn.problem("native model attempt was interrupted", row)
    if not parts:
        return None
    source = as_dict(message.get("source"))
    dimensions = {"native_format_version": version} if version is not None else {}
    return _unit(turn, row, key, source.get("model", active_model), value, parts, "observed",
                 clock=clock, billing_method="api_equivalent", route="standard", **dimensions)


def _dsh_execution(turn, row, step, headers):
    data = row.value["data"]
    source = as_dict(as_dict(data.get("message")).get("source"))
    model = source.get("model")
    fields = {"model": (model, row, "dsh_session.assistant/message.source.model")} if text(model) else {}
    if len(headers) == 1:
        header, = headers
        config = as_dict(as_dict(header.value["data"].get("header")).get("config"))
        same_model = text(model) and config.get("model") == model
        same_provider = "provider" not in source or config.get("provider") == source["provider"]
        if same_model and same_provider and text(effort := config.get("reasoningEffort")):
            fields["reasoning_effort"] = (effort, header, "dsh_session.request/header.config")
    if fields:
        turn.execution_steps.append(ExecutionStep(f"{step}:{row.number}", fields))


def _dsh(rows, active_model, session, prior_turns):
    log = NativeLog(session=session)
    turns, clocks, seen = {}, {}, set()
    ambiguous = {turn for turn, _ in prior_turns}
    latest_steps, headers = {}, defaultdict(list)
    current = None
    for row in rows:
        fields = row.value
        kind = fields.get("type")
        data = as_dict(fields.get("data"))
        if row.number == 1:
            log.session = dsh_session(fields)
            if log.session is None:
                log.reject(row, "invalid or missing DSH session header")
                break
            if type(version := fields.get("version")) in (int, str):
                log.schema = version
            continue
        if not text(kind):
            continue
        if log.session is not None and not (
            _matches(data, sessionId=log.session) and _matches(fields, sessionId=log.session)
        ):
            if kind == "turn/start" or kind in _DSH_ATTEMPTS:
                log.reject(row, f"DSH {kind} reports a different native session")
                break
            continue
        if kind == "turn/start":
            ids = start_ids("dsh-v4", fields)
            current = ids[0] if ids is not None else None
            if current is None:
                continue
            if current in turns or current in ambiguous:
                log.reject(row, "repeated DSH turn/start identity")
                break
            turns[current] = NativeTurn(*ids, row)
            continue
        if kind in {"model/selection", "request/header"}:
            config = data if kind == "model/selection" else as_dict(as_dict(data.get("header")).get("config"))
            if "model" in config:
                active_model = config["model"] if text(config["model"]) else None
            if kind == "request/header" and current in latest_steps:
                step = latest_steps[current]
                if config and _matches(data, turn=current, step=step):
                    headers[current, step].append(row)
            continue
        if kind not in _DSH_TURN_EVENTS:
            continue
        turn_id = data.get("turn", fields.get("turn", current))
        if not identity(turn_id) or turn_id in ambiguous or not _matches(fields, turn=turn_id):
            continue
        turn = turns.get(turn_id)
        if turn is None:
            continue
        if kind == "user/message" and as_dict(data.get("source")).get("kind") == "user":
            if turn.prompt_line is None:
                turn.text, turn.prompt_line = token_text(data.get("content")), row
                turn.boundaries.append(row)
            else:
                # Two user messages cannot prove which local prompt owns the round.
                ambiguous.add(turn_id)
        elif kind == "turn/end" and "turn" in data:
            turn.end(row, as_dict(data.get("reason")).get("kind"), "DSH native turn did not complete normally",
                     model=active_model)
            if current == turn_id:
                current = None
        elif kind in _DSH_ATTEMPTS | _DSH_CLOCKS:
            step = data.get("step")
            if step is not None and not identity(step):
                continue
            clock_key = turn_id, step
            if kind in _DSH_CLOCKS:
                clocks[clock_key] = row
                if kind == "step/start" and current == turn_id and step is not None:
                    latest_steps[turn_id] = step
                continue
            attempt = data.get("attemptId", data.get("attempt"))
            if (attempt is not None and not identity(attempt)) or not _matches(data, attempt=attempt):
                continue
            # Keep the persisted key shape so re-reading an old source does not add a second charge.
            if type(attempt) is int:
                attempt = ("attempt", attempt)
            key = turn_id, step, row.number if attempt is None else attempt
            message_id = as_dict(data.get("message")).get("id")
            message_key = ("message", message_id) if identity(message_id) else None
            if key in seen or message_key in seen:
                continue
            turn.requests.append(row)
            if kind == "assistant/message" and "turn" in data and identity(step):
                _dsh_execution(turn, row, step, headers.pop(clock_key, []))
            unit = _dsh_attempt(turn, row, clocks.get(clock_key), active_model, key, log.schema)
            if unit is not None:
                turn.units.append(unit)
                seen.add(key)
                if message_key is not None:
                    seen.add(message_key)
    for turn_id, turn in turns.items():
        if turn_id in ambiguous:
            turn.text = None
        reason = as_dict(as_dict(turn.terminal.value.get("data")).get("reason")) if turn.terminal else {}
        turn.complete = reason.get("kind") == "completed" and bool(turn.units)
        if turn.complete:
            turn.units[:] = [replace(unit, state="settled") for unit in turn.units]
    log.turns = list(turns.values())
    return log


def parse_native(kind, rows, *, active_model=None, session=None, prior_turns=()):
    """Read native usage from verified line boundaries."""
    if kind == "kimi-wire":
        return _kimi(rows, prior_turns)
    if kind == "dsh-v4":
        return _dsh(rows, active_model, session, prior_turns)
    raise ValueError(f"unsupported native usage log: {kind}")


def scan_native(kind, raw, *, offset=0, number=1, active_model=None, session=None, parser=parse_native):
    """Decode and check a prefix, preserving the first unsafe byte position."""
    rows, decode_issue = decode_rows(raw, offset=offset, number=number, skip_invalid=kind == "dsh-v4")
    log = parser(kind, rows, active_model=active_model, session=session)
    log.rows = rows if log.first_invalid is None else [row for row in rows if row.number < log.first_invalid.number]
    through = log.rows[-1].end if log.rows else offset
    problems = log.problems or ([decode_issue] if decode_issue else [])
    return log, through, problems
