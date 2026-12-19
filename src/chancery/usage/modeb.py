"""Read bound ACP journals without making a retained usage file."""

from collections import defaultdict
from contextlib import ExitStack
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import os
from pathlib import Path
import time

from chancery.common import fingerprint, utc_microseconds
from chancery.state.modeb_projection import (
    TurnProjection, configuration_binding, native_binding, ref_for, select_operation, sent_prompt_sha, turn_model, turn_record,
)
from chancery.state.modeb_schema import dump_json, load_json
from chancery.state.modeb_store import ModeBError, Ref, read_turn_config, read_turn_transcript, read_usage_basis
from chancery.state.modeb_usage import ModeBUsage, pending_usage, qualified_unit, usage_stream
from chancery.state.transcript import (
    SourceRef, SourceUnavailable, _SOURCE_BYTES, _SOURCE_HEADER_BYTES, _native_directory, _open_native,
    _strict_range,
)
from chancery.tasks.acp_configuration import execution_configuration
from chancery.text import contains_credentials

from .native import dsh_log_name, dsh_session, scan_native
from .source import PROVIDERS, MissingZstd, as_dict, at_time, count, decode_zstd, instant, token_text


_KIND = {"kimi": "kimi-wire", "dsh": "dsh-v4"}
_RETRY_US = 30_000_000
_MAX_LATE_UNITS = 32


def grok_prompt_usage(result):
    """One aggregate per prompt. Cache reads are included in input."""
    meta = as_dict(result.get("_meta"))
    value = {**meta, **as_dict(meta.get("usage"))}

    def tokens(name):
        amount = count(value.get(name))
        return amount if amount is not None and amount < 2**63 else None

    inputs, cached = tokens("inputTokens"), tokens("cachedReadTokens")
    if inputs is not None and cached is not None and cached > inputs:
        cached = None
    parts = {
        "input_tokens": inputs, "cache_read_tokens": cached,
        "uncached_input_tokens": inputs - cached if None not in (inputs, cached) else None,
        "cache_creation_input_tokens": tokens("cacheCreationTokens"),
        "output_tokens": tokens("outputTokens"), "reasoning_output_tokens": tokens("reasoningTokens"),
        "total_tokens": tokens("totalTokens"),
    }
    if not any(parts.values()):
        return None
    model = value.get("modelId")
    if not isinstance(model, str) or not model or len(model) > 1024 or "\0" in model or contains_credentials(model):
        model = None
    dimensions = {"billing_method": "api_equivalent", "route": "global", "tier": "standard"}
    if (calls := tokens("modelCalls")) is not None:
        dimensions["model_calls"] = calls
    return parts, model, dimensions


def source_alias(provider, home):
    return f"{provider}-{fingerprint(home)[:24]}"


def _safe_session(session):
    return isinstance(session, str) and session not in ("", ".", "..") and Path(session).name == session


def _paths(provider, root, workspace, session):
    if not _safe_session(session):
        raise SourceUnavailable("binding_mismatch")
    with ExitStack() as stack:
        if provider == "kimi":
            directory = _native_directory(root, ("sessions",), stack)
            suffix = "_" + sha256(workspace.encode()).hexdigest()[:12]
            names = [name for name in os.listdir(directory) if name.startswith("wd_") and name.endswith(suffix)]
            if len(names) != 1:
                raise SourceUnavailable("missing" if not names else "binding_mismatch")
            return [f"sessions/{names[0]}/{session}/agents/main/wire.jsonl"]
        project = "-" + workspace.replace("/", "-") + "--"
        parts = ("sessions", project, session)
        directory = _native_directory(root, parts, stack)
        return ["/".join((*parts, name)) for name in sorted(os.listdir(directory)) if dsh_log_name(name)]


def _kimi_session(root, relative, session):
    parts = relative.split("/")
    if len(parts) != 6 or parts[-3:] != ["agents", "main", "wire.jsonl"] or parts[2] != session:
        raise SourceUnavailable("binding_mismatch")
    with ExitStack() as stack:
        fd, size = _open_native(root, "/".join((*parts[:3], "state.json")), stack)
        if size > _SOURCE_HEADER_BYTES:
            raise SourceUnavailable("binding_mismatch")
        if as_dict(load_json(_strict_range(fd, 0, size, size).decode("utf-8"))).get("id") != session:
            raise SourceUnavailable("binding_mismatch")


def _dsh_header(raw, session, workspace=None):
    fields = raw[:_SOURCE_HEADER_BYTES].split(b"\n", 1)
    header = as_dict(load_json(fields[0].decode("utf-8"))) if len(fields) == 2 else {}
    if dsh_session(header) != session or workspace is not None and header.get("cwd", workspace) != workspace:
        raise SourceUnavailable("binding_mismatch")
    return fields[0] + b"\n"


def _dsh_log_bytes(fd, size, *, allow_partial=False):
    if size > _SOURCE_BYTES:
        raise SourceUnavailable("source_too_large")
    try:
        raw, _ = decode_zstd(_strict_range(fd, 0, size, size), allow_partial=allow_partial)
    except MissingZstd as exc:
        raise SourceUnavailable("unknown_missing_zstd") from exc
    if len(raw) > _SOURCE_BYTES:
        raise SourceUnavailable("source_too_large")
    return raw


def read_dsh_zstd_range(fd, size, offset, length):
    # Offsets address decoded JSONL and remain valid when another frame is appended.
    decoded = _dsh_log_bytes(fd, size, allow_partial=True)
    end = offset + length
    if end > len(decoded):
        raise SourceUnavailable("short_read")
    return decoded[:_SOURCE_HEADER_BYTES], decoded[offset:end]


def _matches_prompt(turn, digest):
    return isinstance(turn.text, str) and sha256(turn.text.encode("utf-8")).hexdigest() == digest


def _public_log_entries(log, turn, kind):
    entries = [{"kind": "turn", "state": "started"}]
    if kind == "dsh-v4":
        for row in log.rows:
            data = as_dict(row.value.get("data"))
            if (row.value.get("type") != "assistant/message" or type(data.get("turn")) is not type(turn.turn)
                    or data.get("turn") != turn.turn):
                continue
            message = as_dict(data.get("message"))
            source = as_dict(message.get("source"))
            if source.get("kind") == "model" or isinstance(source.get("model"), str):
                if text := token_text(message.get("content")):
                    if not contains_credentials(text):
                        entries.append({"kind": "message", "role": "assistant", "text": text})
    if turn.terminal is not None:
        entries.append({"kind": "turn", "state": "ended"})
    return entries


def read_acp_range(source, root, fd, size, session, prompt_sha256):
    provider = {"kimi-wire": "kimi", "dsh-v4": "dsh"}[source.encoding]
    scoped = load_json(source.source_id)
    if source.provider != provider or not isinstance(scoped, list) or len(scoped) != 3 or scoped[0] != session:
        raise SourceUnavailable("binding_mismatch")
    if provider == "dsh" and source.relative_path.endswith((".zst", ".zstd")):
        header, raw = read_dsh_zstd_range(fd, size, source.byte_offset, source.byte_length)
    else:
        raw = _strict_range(fd, source.byte_offset, source.byte_length, size)
        header = os.pread(fd, _SOURCE_HEADER_BYTES, 0) if provider == "dsh" else b""
    if sha256(raw).hexdigest() != source.range_sha256:
        raise SourceUnavailable("digest_mismatch")
    if provider == "kimi":
        _kimi_session(root, source.relative_path, session)
        framed = raw
    else:
        framed = _dsh_header(header, session) + raw
    log, through, _ = scan_native(source.encoding, framed, session=session)
    if len(log.turns) != 1 or through != len(framed):
        raise SourceUnavailable("binding_mismatch")
    turn, = log.turns
    if dump_json([session, turn.turn, turn.prompt]) != source.source_id or not _matches_prompt(turn, prompt_sha256):
        raise SourceUnavailable("binding_mismatch")
    return _public_log_entries(log, turn, source.encoding)


def _late_dsh_units(raw, prefix, originals, source, session):
    units = []
    for prompt_seq, ref, saved in originals:
        turn = prefix[prompt_seq - 1]
        source_id = dump_json([session, turn.turn, turn.prompt])
        if saved.source_id != source_id or saved.root_alias != source.root_alias:
            raise SourceUnavailable("binding_mismatch")
        end = saved.byte_offset + saved.byte_length
        if sha256(raw[saved.byte_offset:end]).hexdigest() != saved.range_sha256:
            raise SourceUnavailable("binding_mismatch")
        for unit in turn.units:
            attempt = unit.lines[0]
            if (unit.state == "settled" and attempt.offset >= end
                    and as_dict(attempt.value.get("data")).get("turn") == turn.turn):
                units.append((ref, source_id, unit))
    return units


def _bound_ranges(ref, native, workspace, slots, through, originals=()):
    root = Path(native.home)
    if not root.is_absolute():
        raise SourceUnavailable("access_denied")
    kind = _KIND[ref.provider]
    selected = []
    missing_zstd = False
    prior_conflict = False
    for path in _paths(ref.provider, root, workspace, native.session_id):
        try:
            with ExitStack() as stack:
                fd, size = _open_native(root, path, stack)
                if size > _SOURCE_BYTES:
                    continue
                raw = (_dsh_log_bytes(fd, size, allow_partial=True)
                       if ref.provider == "dsh" and path.endswith((".zst", ".zstd")) else
                       _strict_range(fd, 0, size, size))
                if ref.provider == "kimi":
                    _kimi_session(root, path, native.session_id)
                else:
                    _dsh_header(raw, native.session_id, workspace)
            log, verified, _ = scan_native(kind, raw, session=native.session_id)
            if native.prompt_seq > len(log.turns):
                continue
            prefix = log.turns[:native.prompt_seq]
            if len(slots) != len(prefix) or not all(
                _matches_prompt(turn, sig) for turn, sig in zip(prefix, slots, strict=True)
            ):
                continue
            turn = prefix[-1]
            if turn.terminal is None and ref.provider != "dsh":
                continue
            start = turn.start.offset
            end = log.turns[native.prompt_seq].start.offset if len(log.turns) > native.prompt_seq else verified
            interval = raw[start:end]
            pointer = SourceRef(
                ref.provider, source_alias(ref.provider, native.home), path,
                dump_json([native.session_id, turn.turn, turn.prompt]), native.connection_id, native.owner_epoch,
                ref.turn_id, start, len(interval), sha256(interval).hexdigest(), kind, 1, max(through, 1),
            )
            late = _late_dsh_units(raw, prefix, originals, pointer, native.session_id) if originals else []
            selected.append((pointer, turn, late))
        except SourceUnavailable as exc:
            missing_zstd |= exc.reason == "unknown_missing_zstd"
            prior_conflict |= exc.reason == "binding_mismatch"
        except (OSError, ValueError):
            continue
    if not selected:
        reason = "binding_mismatch" if prior_conflict else "unknown_missing_zstd" if missing_zstd else "no_native_source"
        raise SourceUnavailable(reason)
    if len({(p.range_sha256, p.source_id, tuple((unit.key, sha256(unit.lines[0].raw).hexdigest())
                                               for _, _, unit in late)) for p, _, late in selected}) != 1:
        raise SourceUnavailable("binding_mismatch")
    return selected[0]


def _prompt_slots(db, ref, prompt_seq):
    rows = db.execute("""
        SELECT b.prompt_seq,b.binding,p.intent,p.phase FROM task t JOIN operation o ON (o.task,o.provider)=(t.id,t.provider)
        JOIN turn b ON b.op=o.id JOIN action p ON p.op=o.id AND p.scope_key='prompt:'||o.id
        WHERE t.task_id=? AND b.prompt_seq<=? ORDER BY b.prompt_seq
    """, (ref.task_id, prompt_seq)).fetchall()
    if (not rows or load_json(rows[0]["binding"]).get("basis") != "session/new"
            or any(row["prompt_seq"] != seq or row["phase"] not in ("sent", "confirmed")
                   for seq, row in enumerate(rows, 1))):
        return ()
    return tuple(sent_prompt_sha(row["intent"]) for row in rows)


def _prior_dsh_ranges(db, ref, turn):
    rows = db.execute("""
        SELECT b.*,b.owner_epoch AS turn_epoch,o.provider,o.operation_id,a.sha AS answer_sha
        FROM task t JOIN operation o ON o.task=t.id AND o.provider=t.provider JOIN turn b ON b.op=o.id
        LEFT JOIN answer_blob a ON a.op=b.op
        WHERE t.task_id=? AND b.native_scope=? AND b.prompt_seq<? AND b.terminal_kind IS NOT NULL
        ORDER BY b.prompt_seq DESC LIMIT ?
    """, (ref.task_id, turn["native_scope"], turn["prompt_seq"], _MAX_LATE_UNITS))
    for row in rows:
        sources = read_turn_transcript(row).get("source_refs", ())
        if pointer := next((value for value in sources if value["encoding"] == "dsh-v4"), None):
            native_ref = Ref(ref.task_id, row["operation_id"], row["turn_id"], "dsh")
            yield row["prompt_seq"], native_ref, SourceRef(**pointer)


def collect_original(state, due, *, now_us):
    """Resolve the session prefix and persist one verified source/settlement barrier."""
    ref = ref_for(due)
    with state.read() as db:
        row = select_operation(db, ref.task_id, operation_id=ref.operation_id)
        turn = turn_record(db, ref)
        if turn is None or (turn["terminal_kind"] is None and ref.provider != "dsh"):
            return
        native = native_binding(turn)
        slots = _prompt_slots(db, ref, native.prompt_seq)
        terminal = turn["terminal_kind"] is not None
        still_open = not terminal and row["active"] and load_json(turn["progress"]).get("phase") not in (
            "interrupted", "degraded",
        )
        stream = usage_stream(ref.provider, native.home, native.session_id)
        originals = tuple(_prior_dsh_ranges(db, ref, turn)) if ref.provider == "dsh" else ()
        current = db.execute("""
            SELECT state,revision,basis FROM usage_ledger WHERE stream=? AND unit_key=?
        """, (stream, f"scan:{ref.turn_id}")).fetchone()
    if current is None or current["state"] not in ("pending", "partial"):
        return
    revision = current["revision"] + 1
    observed_state = load_json(current["basis"]).get("evidence", {}).get("native_state")
    attempt = as_dict(observed_state).get("attempt", 0) + 1

    def scan_row(status, reason, *, more=False):
        retry = now_us if more else now_us + _RETRY_US if still_open or attempt < 3 else None
        scan = pending_usage(ref, stream, state=status, revision=revision, reason=reason,
                             next_due_us=retry if status in ("pending", "partial") else None)
        return replace(scan, basis={**scan.basis, "native_state": {"attempt": attempt}})

    try:
        pointer, original, late_units = _bound_ranges(ref, native, row["workspace"], slots, turn["last_seq"], originals)
    except (SourceUnavailable, OSError, ValueError) as exc:
        reason = exc.reason if isinstance(exc, SourceUnavailable) else "no_native_source"
        with state.write(task=ref, expected_revision=row["revision"]) as tx:
            tx.apply_usage(scan_row("pending" if still_open or attempt < 3 else "unknown", reason))
        return
    usage = ModeBUsage(state)
    values = [qualified_unit(stream, pointer.encoding, pointer.source_id, unit, ref) for unit in original.units]
    if ref.provider == "dsh" and (not terminal or not original.complete):
        values = [replace(value, state="observed") if value.state in ("partial", "settled") else value for value in values]

    late_values = []
    if late_units:
        with state.read() as db:
            known = {known[0] for known in db.execute("SELECT unit_key FROM usage_ledger WHERE stream=? AND kind='unit'", (stream,))}
        late_values = [qualified_unit(stream, pointer.encoding, source_id, unit, owner)
                       for owner, source_id, unit in late_units if f"unit:{fingerprint(unit.key)}" not in known]
    more = len(late_values) > _MAX_LATE_UNITS
    complete = terminal and original.complete and not more
    scan = scan_row("settled" if complete else "partial" if values else "pending",
                    "verified_native_log" if values else "native_usage_pending", more=more)

    def settle(tx, _summary):
        for value in (*values, *late_values[:_MAX_LATE_UNITS]):
            usage.observe_original(tx, value)
        tx.apply_usage(scan)
        if ref.provider == "dsh" and terminal and original.terminal is not None:
            terminal_data = as_dict(original.terminal.value.get("data"))
            if as_dict(terminal_data.get("reason")).get("kind") == "error":
                tx.record_dsh_journal_error(ref, native, original.terminal.reference(pointer.relative_path))
        if terminal and values:
            state.notification_store.publish_event(tx, ref, "usage_settlement", str(revision),
                                                   {"state": scan.state})

    if terminal:
        projection = TurnProjection(state, ref, native)
        projection.summary.set_source(pointer)
        configuration = None
        if original.terminal is not None and (original.execution_steps or original.reply_model is not None):
            configuration = read_turn_config(turn["config"], row["selection"], ref.operation_id, native.connection_id)
            effective = configuration.setdefault("effective", {})
            execution = execution_configuration(original, {
                "provider": ref.provider, "task_id": ref.task_id, "operation_id": ref.operation_id,
                "turn_id": ref.turn_id, "connection_id": native.connection_id,
            })
            fields = effective.setdefault("fields", {})
            for name, fact in execution.pop("fields").items():
                fields.setdefault(name, fact)
            for name, value in execution.items():
                effective.setdefault(name, value)
        projection.barrier(command=settle, config=configuration,
                           expected_revision=row["revision"], task_scope=bool(late_values))
    else:
        with state.write(task=ref.task_id if late_values else ref, expected_revision=row["revision"]) as tx:
            settle(tx, None)


def scan_due(state, *, limit=32):
    now = time.time_ns() // 1000
    with state.read() as db:
        due = db.execute("""
            SELECT t.task_id,o.operation_id,o.provider,b.turn_id,l.stream
            FROM usage_ledger l JOIN operation o ON o.id=l.op JOIN turn b ON b.op=o.id JOIN task t ON t.id=o.task
            WHERE o.provider IN ('kimi','dsh') AND l.kind='scan' AND l.state IN ('pending','partial')
              AND l.next_due_us<=? ORDER BY l.next_due_us,l.id LIMIT ?
        """, (now, limit)).fetchall()
        next_due = db.execute("""
            SELECT min(next_due_us) FROM usage_ledger WHERE kind='scan' AND state IN ('pending','partial')
        """).fetchone()[0]
    for row in due:
        lease = state.leases.try_acquire("host", f"usage:{row['stream']}")
        if lease is not None:
            with lease:
                try:
                    collect_original(state, row, now_us=now)
                except ModeBError as exc:
                    if exc.code != "stale":
                        raise
    return .25 if due else None if next_due is None else max(0, (next_due-now)/1_000_000)


def callee_threads(db):
    return {row[0] for row in db.execute("""
        SELECT DISTINCT lower(json_extract(session_scope,'$[2]'))
        FROM task WHERE provider='codex' AND session_scope IS NOT NULL
    """)}


def is_callee_import(info, threads):
    window = info.get("scope", {})
    session = window.get("caller_session_id")
    return info.get("provider") == "codex" and isinstance(session, str) and session.lower() in threads


def _ledger_scopes(db):
    for row in db.execute("SELECT stream,state,basis FROM usage_ledger WHERE kind='scope' ORDER BY id"):
        basis = load_json(row["basis"])
        if "evidence" in basis:
            info = basis["evidence"]
            yield info, row["state"], [(row["stream"], key) for key in info.get("selected", ())]
        else:
            # Migrated scopes keep the original receipt and full stream/unit pairs.
            legacy = basis["legacy"]
            window = load_json(legacy["binding_json"])
            state = {"complete": "settled", "partial": "partial", "not_applicable": "not_applicable"}.get(
                legacy["state"], "unknown")
            info = {"provider": window.get("provider"), "project": legacy["project_key"],
                    "scope": window, "reason": load_json(legacy["reason_json"])}
            yield info, state, [tuple(pair) for pair in basis["selected"]]


_ALIASES = {
    "total": "total_tokens", "input": "input_tokens", "output": "output_tokens",
    "cache_read": "cache_read_tokens", "cache_write": "cache_write_tokens",
    "cache_read_input_tokens": "cache_read_tokens", "cache_write_input_tokens": "cache_write_tokens",
    "cached_input": "cached_input_tokens", "reasoning": "reasoning_output_tokens",
    "reasoning_tokens": "reasoning_output_tokens",
}


def _dimensions(info, legacy):
    return info.get("billing_dimensions") or load_json(legacy.get("billing_dimensions_json") or "{}")


def provider_cost_rows(db, provider, pricing, since_us, until_us):
    """Stream each attributed or explicitly selected unit once, without reading turns."""
    selected = defaultdict(list)
    for info, state, members in _ledger_scopes(db):
        if info.get("provider") != provider or state == "not_applicable":
            continue
        window = info.get("scope", {})
        for member in members:
            selected[member].append(window)
        if state != "settled":
            yield None, None, (window,)

    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    rows = db.execute("""
        SELECT l.stream,l.unit_key,l.kind,l.op,l.state,l.model,l.native_us,l.parts,l.basis,o.accepted_us
        FROM usage_ledger l LEFT JOIN operation o ON o.id=l.op
        WHERE l.kind IN ('unit','scan') AND l.state != 'not_applicable'
          AND (o.provider=? OR (l.op IS NULL AND l.kind='unit'))
          AND (l.native_us IS NULL OR l.native_us BETWEEN ? AND ?)
    """, (provider, since_us, until_us))
    for row in rows:
        scopes = selected.get((row["stream"], row["unit_key"])) if row["op"] is None else None
        if row["op"] is None and not scopes:
            continue
        stamp = row["native_us"]
        if row["kind"] == "scan":
            # A partial scan can still be missing units even alongside a settled one.
            if row["state"] != "settled" and load_json(row["basis"]).get("native_state") not in ("complete", "not_sent"):
                yield stamp if stamp is not None else row["accepted_us"], None, ()
            continue
        cost = None
        if row["state"] == "settled" and stamp is not None:
            parts = load_json(row["parts"])
            basis = read_usage_basis(row["basis"], parts, None, provider)
            dimensions = _dimensions(basis.get("evidence", {}), basis.get("legacy", {}))
            normalized = {_ALIASES.get(k, k): v for k, v in parts.items()}
            consistent = all(normalized[_ALIASES.get(k, k)] == v for k, v in parts.items())
            if isinstance(dimensions, dict) and consistent:
                date = (epoch + timedelta(microseconds=stamp)).isoformat()
                price = pricing.price(provider, row["model"], date, normalized, dimensions)
                cost = price["cost_usd"]
        yield stamp, cost, scopes


def ledger_entries(db, scope, pricing):
    """Read and price the selected units and no-task caller scopes."""
    selected, scopes = defaultdict(list), []
    completed = set()
    threads = callee_threads(db)
    for info, state, members in _ledger_scopes(db):
        if (is_callee_import(info, threads) or scope.get("provider") not in (None, info.get("provider"))
                or scope.get("project") not in (None, info.get("project"))
                or scope.get("task_id") is not None or scope.get("turn_id") is not None):
            continue
        window = info.get("scope", {})
        if (scope.get("since") and window.get("until") and instant(window["until"]) < instant(scope["since"])
                or scope.get("until") and window.get("since") and instant(window["since"]) > instant(scope["until"])):
            continue
        key = tuple(window.get(field) for field in ("provider", "task_id", "operation_id", "turn_id", "prompt_sha256"))
        if state == "settled" and window.get("completed_turn") and all(key):
            completed.add(key)
        if state not in ("settled", "not_applicable"):
            scopes.append((info, state, members, key))
        for member in members:
            selected[member].append(info)

    bounds = tuple(utc_microseconds(instant(scope[key])) if scope.get(key) else default
                   for key, default in (("since", -(2**63)), ("until", 2**63 - 1)))
    records, scans, sources, by_project = [], [], {}, defaultdict(list)
    counted_operations = set()
    for row in db.execute("""
        WITH ledger AS (
            SELECT * FROM usage_ledger WHERE kind IN ('unit','scan') AND native_us IS NOT NULL AND native_us BETWEEN ? AND ?
            UNION ALL
            SELECT * FROM usage_ledger WHERE kind IN ('unit','scan') AND native_us IS NULL
        )
        SELECT l.*,t.task_id,t.project_key,o.operation_id,o.provider,o.selection,b.turn_id,b.connection_id,
               b.binding,b.native_scope,b.owner_epoch AS turn_epoch,b.prompt_seq,b.config,b.attribution,o.business
        FROM ledger l LEFT JOIN operation o ON o.id=l.op LEFT JOIN task t ON (t.id,t.provider)=(o.task,o.provider)
        LEFT JOIN turn b ON b.op=o.id
        ORDER BY l.id
    """, bounds):
        stored_parts = load_json(row["parts"])
        basis = read_usage_basis(row["basis"], stored_parts, row["turn_id"], row["provider"])
        info = basis.get("evidence", {})
        legacy = basis.get("legacy", {})
        provider = row["provider"] or info.get("provider") or PROVIDERS.get(row["source_kind"])
        windows = selected[row["stream"], row["unit_key"]]
        projects = {ref["project"] for ref in windows}
        if row["project_key"] is not None:
            projects.add(row["project_key"])
        if (scope.get("provider") not in (None, provider)
                or scope.get("task_id") not in (None, row["task_id"])
                or scope.get("turn_id") not in (None, row["turn_id"])
                or scope.get("project") is not None and scope["project"] not in projects
                or row["operation_id"] is None and not windows):
            continue
        config = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
        model, timestamp, time_basis = row["model"], row["native_us"], info.get("time_basis", legacy.get("time_basis"))
        if provider == "codex" and row["kind"] == "unit":
            observed_model = turn_model(config)
            model = model or observed_model.get("value")
            if timestamp is None and type(observed_model.get("observed_us")) is int:
                timestamp, time_basis = observed_model["observed_us"], "codex_config_observed"
        if timestamp is not None and not bounds[0] <= timestamp <= bounds[1]:
            continue
        date = at_time(datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=timestamp)) if timestamp is not None else None
        parts = {_ALIASES.get(name, name): amount for name, amount in stored_parts.items()}
        if row["state"] == "conflict":
            parts = {}
        counted = parts.get("total_tokens")
        verified_total = row["state"] == "settled" or (
            provider == "dsh" and row["source_kind"] == "dsh-v4" and row["state"] == "observed"
            and info.get("source_status") == "verified"
        )
        reasons = info.get("reason") or load_json(legacy.get("reason_json") or "[]")
        reasons = [reasons] if isinstance(reasons, str) else list(reasons)
        if basis.get("conflict"):
            reasons.append(basis["conflict"])
        entry = {key: row[key] for key in ("task_id", "turn_id", "operation_id", "source_kind", "state")}
        entry.update(provider=provider, project=row["project_key"] or scope.get("project"),
                     model=model, native_at=date, time_basis=time_basis, token_components=parts,
                     native_unit_key=row["unit_key"], total_tokens=counted if verified_total else None,
                     reported_settled_tokens=counted, source_refs=[info["source_ref"]] if info.get("source_ref") else [],
                     unknown_limits=reasons)
        if row["config"] is not None:
            (config.get("effective") or {}).pop("program", None)
            attribution = load_json(row["attribution"])
            entry.update(turn_configuration={**config, **configuration_binding(row)},
                         answer_attribution=attribution, final=attribution.get("final") is True,
                         business_outcome=row["business"])
        if row["kind"] == "scan":
            if row["state"] != "settled":
                scans.append(entry)
            continue
        dimensions = _dimensions(info, legacy)
        if provider == "dsh":
            entry["native_format_version"] = dimensions.get("native_format_version")
        entry["pricing"] = pricing.price(provider, model, date, parts, dimensions,
                                         time_basis=entry["time_basis"], issues=reasons if row["state"] == "conflict" else ())
        records.append(entry)
        if verified_total and counted is not None:
            counted_operations.add(row["operation_id"])
        for project in projects - {None}:
            by_project[project].append(entry)
        for source in entry["source_refs"]:
            sources[fingerprint(source)] = {"source_kind": row["source_kind"], **source}
    pending = [{"provider": info.get("provider"), "project": info.get("project"), "scope": info.get("scope", {}),
                "state": state, "total_tokens": None, "unknown_limits": info.get("reason", [])}
               for info, state, members, key in scopes if not members or key not in completed]
    pending.extend(scan for scan in scans if scan["operation_id"] not in counted_operations)
    return records, pending, sources, by_project
