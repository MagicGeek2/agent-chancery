"""Settlement units in explicitly selected caller logs."""

from collections import Counter, defaultdict
from functools import partial
from pathlib import Path

from chancery.native.codex.settings import observed_service_tier
from chancery.text import contains_credentials

from .normalization import CODEX_WRITE_COUNTERS, counter_names
from .source import (CLAUDE_PARTS, Batch, Problem, Unit, as_dict, claude_parts, count, decode_rows, decoded,
                     first_record, merge_units, source_info, text, utc)


PRIMARY = ("input_tokens", "output_tokens", "total_tokens")
OPTIONAL = {"cache_read_tokens": counter_names("cache_read_tokens"), "cache_write_tokens": CODEX_WRITE_COUNTERS,
            "reasoning_output_tokens": counter_names("reasoning_output_tokens")}


def _primary(value):
    value = as_dict(value)
    incoming, outgoing, total = (count(value.get(key)) for key in PRIMARY)
    if incoming is None or outgoing is None or total != incoming + outgoing:
        return None
    return incoming, outgoing, total


def codex_identity(header):
    header = as_dict(header)
    payload = as_dict(header.get("payload"))
    session = payload.get("id", payload.get("session_id"))
    if header.get("type") != "session_meta" or not text(session):
        raise ValueError("caller snapshot has no unique session identity")
    return session, _workspace(payload.get("cwd"))


def _workspace(value):
    return value if text(value) and "\0" not in value and Path(value).is_absolute() else None


def _turn_context(payload: dict, previous: dict[str, str | None]) -> dict[str, str | None]:
    # Snapshot each update. A conflict stays unknown for the rest of this turn.
    facts = previous.copy()
    if "model" in payload:
        model = payload["model"]
        if not text(model) or len(model) > 1024 or not model.isprintable() or contains_credentials(model):
            model = None
        facts["model"] = model if facts.get("model", model) == model else None
    for key in ("service_tier", "serviceTier", "tier"):
        if key in payload:
            tier = observed_service_tier(payload, key)
            facts["tier"] = tier if tier and len(tier) <= 128 and facts.get("tier", tier) == tier else None
    return facts


def codex(raw, source, *, baseline_bytes=0):
    rows, problem = decode_rows(raw)
    session, project = codex_identity(rows[0].value if rows else None)
    records, supplements = [], defaultdict(list)
    context: dict[str, str | None] = {}
    active_turn = None
    previous = (0, 0, 0)
    through = rows[-1].end
    for line in rows[1:]:
        row = line.value
        payload = as_dict(row.get("payload"))
        kind, payload_kind = row.get("type"), payload.get("type")
        if kind == "session_meta":
            problem = Problem("caller snapshot has a second session header", line.number, "failed")
            through = line.offset
            break
        # Match the rollout boundaries in state.transcript. token_count often
        # has no turn_id, so retain the active context until a real boundary.
        turn = payload.get("turn_id")
        same_session = all(payload.get(key, session) == session for key in ("thread_id", "session_id"))
        if kind == "event_msg" and payload_kind in ("task_started", "turn_started", "task_complete", "turn_aborted"):
            context = {}
            active_turn = turn if payload_kind in ("task_started", "turn_started") and same_session else None
        if kind == "turn_context":
            if not same_session or "turn_id" in payload and not text(turn):
                active_turn, context = None, {}
            else:
                if turn is None and not context:
                    turn = active_turn  # Only a preceding start event can supply this ID.
                prior = context if turn is not None and turn == active_turn else {}
                context = _turn_context(payload, prior)
                active_turn = turn
            continue
        if kind == "token_usage_record" or payload_kind == "token_usage_record":
            declared = [payload[k] for k in ("thread_id", "session_id") if k in payload]
            match = payload.get("thread_token_usage", payload.get("total_token_usage"))
            if declared and all(value == session for value in declared) and (base := _primary(match)) is not None:
                supplements[base].append((line, match))
        if kind != "event_msg" or payload_kind != "token_count":
            continue
        if not same_session or "turn_id" in payload and (not text(turn) or turn != active_turn):
            active_turn, context = None, {}
        current = as_dict(payload.get("info")).get("total_token_usage")
        if current is None:
            continue
        base = _primary(current)
        if base is None or any(now < old for now, old in zip(base, previous)):
            problem = Problem("invalid or regressing caller cumulative token components", line.number, "failed")
            through = line.offset
            break
        if not records or current != records[-1][1]:
            records.append((line, current, base, context))
        previous = base
    units, before, before_raw = [], dict.fromkeys((*PRIMARY, *OPTIONAL), 0), {}
    for line, raw_counts, base, context in records:
        cumulative = dict(zip(PRIMARY, base))
        corroboration = [item for item in supplements[base] if line.offset >= baseline_bytes or item[0].end <= baseline_bytes]
        evidence = [raw_counts, *(item for _, item in corroboration)]
        parts = {key: cumulative[key] - before[key] for key in PRIMARY}
        for key, names in OPTIONAL.items():
            possibilities = [item[name] for item in evidence for name in names if name in item]
            # Only absence means zero. Explicit invalid or conflicting writes
            # must survive the ledger's omission of missing numeric components.
            if key == "cache_write_tokens" and not possibilities:
                possibilities = [0]
            prior = before.get(key)
            if not possibilities:
                if units and prior is not None:
                    parts[key] = None  # This frontier omitted a previously reported component.
                continue
            present = count(possibilities[0])
            parent = "output_tokens" if key == "reasoning_output_tokens" else "input_tokens"
            if (present is None or present > cumulative[parent]
                    or not all(type(value) is int and value == present for value in possibilities)):
                present = None
            cumulative[key] = present
            delta = present - prior if present is not None and prior is not None else None
            parts[key] = delta if delta is not None and 0 <= delta <= parts[parent] else None
        read, written = parts.get("cache_read_tokens"), parts.get("cache_write_tokens")
        if read is not None and written is not None:
            if read + written <= parts["input_tokens"]:
                parts["uncached_input_tokens"] = parts["input_tokens"] - read - written
            else:
                parts.update(cache_read_tokens=None, cache_write_tokens=None)
        refs = (line, *(ref for ref, _ in corroboration))
        info = as_dict(as_dict(line.value.get("payload")).get("info"))
        last = as_dict(info.get("last_token_usage"))
        dims: dict[str, object] = {"request_level": _primary(last) == tuple(parts[k] for k in PRIMARY)}
        if parts.get("cache_write_tokens") is None:
            dims["invalid_counters"] = True
        if "tier" in context:
            dims["tier"] = context["tier"]
        units.append(Unit((line.number,), context.get("model"), utc(line.value.get("timestamp")), "token_count",
                          {"cumulative": raw_counts, "previous": before_raw}, parts, "settled", refs, dimensions=dims))
        before, before_raw = cumulative, raw_counts
    return Batch("codex-rollout", (session,), source, raw, units, through, [problem] if problem else [], project=project)


def _claude_inputs(raw, source):
    rows, problem = decode_rows(raw)
    groups, workspaces, problems = defaultdict(list), defaultdict(set), [problem] if problem else []
    for line in rows:
        row = line.value
        session = row.get("sessionId")
        if text(session) and (workspace := _workspace(row.get("cwd"))) is not None:
            workspaces[session].add(workspace)
        if row.get("type") != "assistant":
            continue
        message, agent = row.get("message"), row.get("agentId")
        if not text(session) or not isinstance(message, dict) or not text(message.get("id")) or agent is not None and not text(agent):
            problems.append(Problem("reply/session/agent identity missing or invalid", line.number, "failed"))
            continue
        groups[session].append((message["id"], utc(row.get("timestamp")), line))
    through = rows[-1].end if rows else 0
    projects = {key: next(iter(values)) for key, values in workspaces.items() if len(values) == 1}
    inputs = [(Batch("claude-jsonl", (session,), source, raw, [], through, project=projects.get(session)), replies)
              for session, replies in groups.items()]
    return inputs, problems


def _claude_batch(batch, replies, eligible=None):
    for message_id, at, line in replies:
        if eligible is not None and (batch.scope[0], message_id) not in eligible:
            continue
        row = line.value
        message = row["message"]
        usage = message.get("usage")
        if not isinstance(usage, dict):
            batch.problems.append(Problem("assistant usage missing or invalid", line.number))
            usage = {}
        model = message.get("model")
        parts = claude_parts(usage)
        dimensions = {"billing_method": "api_equivalent", "agent_id": row.get("agentId"),
                      "sidechain": row.get("isSidechain") is True}
        for key, field, default in (("route", "inference_geo", "global"), ("tier", "service_tier", "standard"),
                                    ("speed", "speed", "standard")):
            value = usage.get(field)
            dimensions[key] = default if value is None else value
        issues = tuple(f"missing or invalid {field}" for key, field in CLAUDE_PARTS.items() if parts[key] is None)
        batch.units.append(Unit((message_id,), model if text(model) else None, at, "assistant.timestamp",
                                usage, parts, "partial" if issues else "settled", (line,), issues, dimensions))
    return batch


def claude(raw, source):
    inputs, problems = _claude_inputs(raw, source)
    batches = [_claude_batch(*item) for item in inputs]
    problems.extend(p for batch in batches for p in batch.problems)
    return batches, problems


def claude_replies(batches):
    """Use the same settlement merger as the ledger, retaining all source lines."""
    replies = {}
    for batch in batches:
        for unit in batch.units:
            key = batch.scope[0], unit.key[0]
            previous, refs = replies.get(key, (None, []))
            refs.extend({"source": batch.source, "line": line.number} for line in unit.lines)
            replies[key] = (merge_units(previous, unit, batch.kind) if previous else unit), refs
    return replies


def _named_paths(paths, include_subagents):
    for name in paths:
        path = Path(name).expanduser()
        yield path.resolve()
        if include_subagents:
            stem = path.name.removesuffix(".gz").removesuffix(".jsonl")
            yield from (child.resolve() for child in sorted((path.parent / stem / "subagents").glob("*.jsonl")))


def _eligible(inputs, since, until, problems):
    if not (since or until):
        return None
    first = {}
    # Batch order preserves explicit file order and first appearance of each session in a file.
    for batch, replies in inputs:
        for message_id, at, line in replies:
            key = batch.scope[0], message_id
            previous = first.get(key)
            if previous is None or (at or "~") < (previous[0] or "~"):
                first[key] = at, line.number, batch.source
    selected = set()
    for key, (at, line, name) in first.items():
        if at is None:
            problems.append(Problem("cannot bind reply to selected interval: timestamp missing", line).describe(name))
        elif (not since or at >= since) and (not until or at <= until):
            selected.add(key)
    return selected


def named_batches(paths, kind, selection, root, ingest):
    selected = dict.fromkeys(_named_paths(paths, selection["include_subagents"]))
    names = Counter(path.name for path in selected)
    sources, prepared, problems, inputs = [], [], [], []
    since, until = selection["since"], selection["until"]
    for index, path in enumerate(selected):
        name = path.relative_to(root).as_posix() if root and path.is_relative_to(root) else path.name
        if names[path.name] > 1 and name == path.name:
            name = f"{index}:{name}"
        try:
            stored = path.read_bytes()
            raw = decoded(stored, path.name)
        except (OSError, EOFError, ValueError):
            problems.append(Problem("named original is unavailable or unreadable", state="failed").describe(name))
            continue
        sources.append(source_info(name, stored))
        if kind == "codex-rollout":
            session, _ = codex_identity(first_record(raw))
            prepared.append(((session,), partial(codex, raw, name)))
            continue
        groups, issues = _claude_inputs(raw, name)
        if not groups and not issues:
            raise ValueError(f"no Claude assistant usage records in {name}")
        problems.extend(p.describe(name) for p in issues)
        inputs.extend(groups)
    eligible = _eligible(inputs, since, until, problems)
    prepared.extend((batch.scope, partial(_claude_batch, batch, replies, eligible)) for batch, replies in inputs)
    batches = [ingest.capture(kind, scope, load, caller_selection=selection) if ingest else load()
               for scope, load in prepared]
    problems.extend(p.describe(batch.source) for batch in batches for p in batch.problems)
    if ingest:
        ingest.missing_callers(kind, selection, problems)
    return batches, sources, problems
