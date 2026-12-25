"""Read bound ACP journals without making a retained usage file."""

from collections import defaultdict
from contextlib import ExitStack
from dataclasses import replace
from hashlib import sha256
import os
from pathlib import Path
import time

from chancery.common import fingerprint, utc_microseconds
from chancery.state import is_terminal_state_error
from chancery.state.modeb_projection import (
    TurnProjection, configuration_binding, native_binding, ref_for, select_operation, sent_prompt_sha, turn_record,
)
from chancery.state.modeb_schema import dump_json, load_json, load_trusted_json
from chancery.state.modeb_store import ModeBError, Ref, read_turn_config, read_turn_transcript, read_usage_basis
from chancery.state.modeb_usage import ModeBUsage, pending_usage, qualified_unit, usage_stream
from chancery.state.transcript import (
    SourceRef, SourceUnavailable, _SOURCE_BYTES, _SOURCE_HEADER_BYTES, _USAGE_SOURCE_BYTES,
    _native_directory, _open_native, _strict_range,
)
from chancery.tasks.acp_configuration import execution_configuration
from chancery.text import contains_credentials

from .normalization import PricingEvidence, native_dimensions, normalize, timestamp
from .native import dsh_log_name, dsh_session, scan_native
from .source import PROVIDERS, MissingZstd, as_dict, count, decode_zstd, instant, token_text


_KIND = {"kimi": "kimi-wire", "dsh": "dsh-v4"}
_RETRY_US = 30_000_000
_MAX_LATE_UNITS = 32


def grok_prompt_usage(result):
    """One aggregate per prompt. Cache reads are included in input."""
    meta = as_dict(result.get("_meta"))
    usage = as_dict(meta.get("usage"))
    value = {**meta, **usage}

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
    dimensions = native_dimensions(value)
    # In grok >= 2.0.21 ACP session/prompt responses, `_meta.usage` holds the authoritative
    # prompt-aggregate cumulative counters across all modelCalls, while top-level `_meta.totalTokens`
    # reports the final context window occupancy (matching `_meta.usage.totalTokens` on single-call
    # prompts, and strictly <= `_meta.usage.totalTokens` on multi-call prompts).
    calls = tokens("modelCalls")
    meta_total_is_context = (
        "totalTokens" in usage and "totalTokens" in meta
        and count(meta.get("totalTokens")) is not None
        and count(usage.get("totalTokens")) is not None
        and 0 <= meta["totalTokens"] <= usage["totalTokens"]
        and count(usage.get("inputTokens")) is not None
        and count(usage.get("outputTokens")) is not None
        and usage["inputTokens"] + usage["outputTokens"] == usage["totalTokens"]
        and calls is not None and calls > 1
    )
    if any(
        key in usage and key in meta
        and (type(meta[key]) is not type(usage[key]) or meta[key] != usage[key])
        and not (key == "totalTokens" and meta_total_is_context)
        for key in ("modelId", "inputTokens", "cachedReadTokens", "outputTokens", "totalTokens",
                    "cacheCreationTokens", "reasoningTokens", "modelCalls")
    ):
        dimensions["invalid_counters"] = True
    if (dimensions.get("invalid_counters") or "modelId" in value and model is None
            or any(tokens(key) is None for key in ("inputTokens", "cachedReadTokens", "outputTokens", "totalTokens"))
            or any(key in value and tokens(key) is None for key in ("reasoningTokens", "cacheCreationTokens", "modelCalls"))
            or cached is None or inputs + parts["output_tokens"] != parts["total_tokens"]
            or (parts["reasoning_output_tokens"] or 0) > parts["output_tokens"]
            or cached + (parts["cache_creation_input_tokens"] or 0) > inputs
            or tokens("modelCalls") == 0):
        dimensions["invalid_counters"] = True
        # The controller settles only a verified total. Keep independent raw
        # components for diagnostics without crediting an inconsistent turn.
        parts["total_tokens"] = parts["uncached_input_tokens"] = None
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
            entries = os.listdir(directory)

            def _wd_dirs_for(path_str):
                suffix = "_" + sha256(path_str.encode()).hexdigest()[:12]
                return [name for name in entries if name.startswith("wd_") and name.endswith(suffix)]

            def _has_wire(wd_name):
                rel = f"sessions/{wd_name}/{session}/agents/main/wire.jsonl"
                try:
                    with ExitStack() as probe:
                        _open_native(root, rel, probe)
                    return True
                except (OSError, SourceUnavailable):
                    return False

            exact = _wd_dirs_for(workspace)
            if len(exact) > 1:
                raise SourceUnavailable("binding_mismatch")
            if len(exact) == 1 and _has_wire(exact[0]):
                return [f"sessions/{exact[0]}/{session}/agents/main/wire.jsonl"]

            # Kimi keys sessions by the Git repository root (`wd_<repo>_<sha12(git_root)>`) when
            # started in a subdirectory workspace, while recording the exact workspace in `state.json["cwd"]`.
            seen_wd = set(exact)
            ws_path = Path(workspace)
            candidates = [str(parent) for parent in ws_path.parents if str(parent) != workspace]
            try:
                resolved_ws = ws_path.resolve()
            except OSError:
                resolved_ws = ws_path
            if str(resolved_ws) != workspace:
                candidates.insert(0, str(resolved_ws))
                for parent in resolved_ws.parents:
                    parent_str = str(parent)
                    if parent_str != workspace and parent_str not in candidates:
                        candidates.append(parent_str)
            ancestor_hits = []
            for candidate in candidates:
                for wd_name in _wd_dirs_for(candidate):
                    if wd_name in seen_wd:
                        continue
                    seen_wd.add(wd_name)
                    if _has_wire(wd_name):
                        ancestor_hits.append(f"sessions/{wd_name}/{session}/agents/main/wire.jsonl")
            if len(ancestor_hits) == 1:
                return ancestor_hits
            if len(ancestor_hits) > 1:
                raise SourceUnavailable("binding_mismatch")
            if len(exact) == 1:
                return [f"sessions/{exact[0]}/{session}/agents/main/wire.jsonl"]
            raise SourceUnavailable("missing")
        project = "-" + workspace.replace("/", "-") + "--"
        parts = ("sessions", project, session)
        directory = _native_directory(root, parts, stack)
        return ["/".join((*parts, name)) for name in sorted(os.listdir(directory)) if dsh_log_name(name)]


def _kimi_session(root, relative, session, workspace=None, *, require_cwd=False):
    parts = relative.split("/")
    if len(parts) != 6 or parts[-3:] != ["agents", "main", "wire.jsonl"] or parts[2] != session:
        raise SourceUnavailable("binding_mismatch")
    with ExitStack() as stack:
        fd, size = _open_native(root, "/".join((*parts[:3], "state.json")), stack)
        if size > _SOURCE_HEADER_BYTES:
            raise SourceUnavailable("binding_mismatch")
        state_doc = as_dict(load_json(_strict_range(fd, 0, size, size).decode("utf-8")))
        if state_doc.get("id") != session:
            raise SourceUnavailable("binding_mismatch")
        if workspace is not None:
            state_cwd = state_doc.get("cwd")
            if isinstance(state_cwd, str) and state_cwd:
                if state_cwd != workspace:
                    cwd_path = Path(state_cwd)
                    if not cwd_path.is_absolute():
                        raise SourceUnavailable("binding_mismatch")
                    try:
                        ws_res = Path(workspace).resolve()
                        cwd_res = cwd_path.resolve()
                    except OSError as exc:
                        raise SourceUnavailable("binding_mismatch") from exc
                    if ws_res != cwd_res and not ws_res.is_relative_to(cwd_res):
                        raise SourceUnavailable("binding_mismatch")
            elif require_cwd:
                raise SourceUnavailable("binding_mismatch")


def _dsh_header(raw, session, workspace=None):
    fields = raw[:_SOURCE_HEADER_BYTES].split(b"\n", 1)
    header = as_dict(load_json(fields[0].decode("utf-8"))) if len(fields) == 2 else {}
    if dsh_session(header) != session or workspace is not None and header.get("cwd", workspace) != workspace:
        raise SourceUnavailable("binding_mismatch")
    return fields[0] + b"\n"


def _dsh_log_bytes(fd, size, *, allow_partial=False):
    if size > _USAGE_SOURCE_BYTES:
        raise SourceUnavailable("source_too_large")
    try:
        raw, _ = decode_zstd(_strict_range(fd, 0, size, size), allow_partial=allow_partial)
    except MissingZstd as exc:
        raise SourceUnavailable("unknown_missing_zstd") from exc
    if len(raw) > _USAGE_SOURCE_BYTES:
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


def _bound_ranges(ref, native, workspace, slots, through, originals=(), prior_kimi=()):
    root = Path(native.home)
    if not root.is_absolute():
        raise SourceUnavailable("access_denied")
    kind = _KIND[ref.provider]
    selected = []
    missing_zstd = False
    prior_conflict = False
    too_large = False
    for path in _paths(ref.provider, root, workspace, native.session_id):
        try:
            with ExitStack() as stack:
                fd, size = _open_native(root, path, stack)
                if size > _USAGE_SOURCE_BYTES:
                    too_large = True
                    continue
                raw = (_dsh_log_bytes(fd, size, allow_partial=True)
                       if ref.provider == "dsh" and path.endswith((".zst", ".zstd")) else
                       _strict_range(fd, 0, size, size))
                if ref.provider == "kimi":
                    exact_suffix = "_" + sha256(workspace.encode()).hexdigest()[:12]
                    is_exact_wd = path.split("/")[1].endswith(exact_suffix)
                    _kimi_session(root, path, native.session_id, workspace=workspace, require_cwd=not is_exact_wd)
                else:
                    _dsh_header(raw, native.session_id, workspace)
            log, verified, _ = scan_native(kind, raw, session=native.session_id)
            if ref.provider == "kimi":
                slot_indices = [idx for idx, item in enumerate(log.turns) if not item.synthetic_notify]
            else:
                slot_indices = list(range(len(log.turns)))
            if native.prompt_seq > len(slot_indices):
                continue
            prefix = [log.turns[idx] for idx in slot_indices[:native.prompt_seq]]
            if len(slots) != len(prefix) or not all(
                _matches_prompt(turn, sig) for turn, sig in zip(prefix, slots, strict=True)
            ):
                continue
            turn_idx = slot_indices[native.prompt_seq - 1]
            turn = log.turns[turn_idx]
            if turn.terminal is None and ref.provider != "dsh":
                continue
            start = turn.start.offset
            end = log.turns[turn_idx + 1].start.offset if turn_idx + 1 < len(log.turns) else verified
            interval = raw[start:end]
            pointer = SourceRef(
                ref.provider, source_alias(ref.provider, native.home), path,
                dump_json([native.session_id, turn.turn, turn.prompt]), native.connection_id, native.owner_epoch,
                ref.turn_id, start, len(interval), sha256(interval).hexdigest(), kind, 1, max(through, 1),
            )
            late = _late_dsh_units(raw, prefix, originals, pointer, native.session_id) if originals else []
            if ref.provider == "kimi":
                prior_map = dict(prior_kimi)
                prior_map[native.prompt_seq] = ref
                for seq_num in range(1, native.prompt_seq + 1):
                    owner_ref = prior_map.get(seq_num)
                    if owner_ref is None:
                        continue
                    slot_i = slot_indices[seq_num - 1]
                    next_i = slot_indices[seq_num] if seq_num < len(slot_indices) else len(log.turns)
                    for extra in log.turns[slot_i + 1:next_i]:
                        if extra.synthetic_notify and extra.units:
                            extra_sid = dump_json([native.session_id, extra.turn, extra.prompt])
                            for extra_unit in extra.units:
                                if extra_unit.state == "settled":
                                    late.append((owner_ref, extra_sid, extra_unit))
                                elif (extra.terminal is not None and extra_unit.state == "observed"
                                      and len(extra_unit.lines) >= 2):
                                    late.append((owner_ref, extra_sid, replace(extra_unit, state="settled")))
            selected.append((pointer, turn, late))
        except SourceUnavailable as exc:
            missing_zstd |= exc.reason == "unknown_missing_zstd"
            prior_conflict |= exc.reason == "binding_mismatch"
            too_large |= exc.reason == "source_too_large"
        except (OSError, ValueError):
            continue
    if not selected:
        reason = (
            "binding_mismatch" if prior_conflict
            else "unknown_missing_zstd" if missing_zstd
            else "source_too_large" if too_large
            else "no_native_source"
        )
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


def _prior_kimi_refs(db, ref, turn):
    rows = db.execute("""
        SELECT b.prompt_seq, o.operation_id, b.turn_id
        FROM task t JOIN operation o ON o.task=t.id AND o.provider=t.provider JOIN turn b ON b.op=o.id
        WHERE t.task_id=? AND b.native_scope=? AND b.prompt_seq<?
        ORDER BY b.prompt_seq DESC LIMIT ?
    """, (ref.task_id, turn["native_scope"], turn["prompt_seq"], _MAX_LATE_UNITS))
    for row in rows:
        yield row["prompt_seq"], Ref(ref.task_id, row["operation_id"], row["turn_id"], "kimi")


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
        prior_kimi = tuple(_prior_kimi_refs(db, ref, turn)) if ref.provider == "kimi" else ()
        current = db.execute("""
            SELECT state,revision,basis FROM usage_ledger WHERE stream=? AND unit_key=?
        """, (stream, f"scan:{ref.turn_id}")).fetchone()
    if current is None or current["state"] not in ("pending", "partial"):
        return
    revision = current["revision"] + 1
    observed_state = load_json(current["basis"]).get("evidence", {}).get("native_state")
    attempt = as_dict(observed_state).get("attempt", 0) + 1

    def scan_row(status, reason, *, more=False, terminal_native=False):
        retry = (
            now_us if more
            else None if terminal_native
            else now_us + _RETRY_US if still_open or attempt < 3
            else None
        )
        scan = pending_usage(ref, stream, state=status, revision=revision, reason=reason,
                             next_due_us=retry if status in ("pending", "partial") else None)
        return replace(scan, basis={**scan.basis, "native_state": {"attempt": attempt}})

    try:
        pointer, original, late_units = _bound_ranges(
            ref, native, row["workspace"], slots, turn["last_seq"], originals, prior_kimi,
        )
    except (SourceUnavailable, OSError, ValueError) as exc:
        reason = exc.reason if isinstance(exc, SourceUnavailable) else "no_native_source"
        with state.write(task=ref, expected_revision=row["revision"]) as tx:
            tx.apply_usage(scan_row("pending" if still_open or attempt < 3 else "unknown", reason))
        return
    usage = ModeBUsage(state)
    # When both Chancery and the native log have reached terminal state on a cancelled/failed/aborted
    # turn, already-billed verified LLM steps settle rather than staying perpetually observed/partial
    # and leaking PAYG cash holds, while the turn-level scan stays `partial` (no further retries).
    terminal_non_completed = (
        terminal and original.terminal is not None and not original.complete
        and (
            ref.provider != "kimi"
            or turn["terminal_kind"] != "completed"
            or original.terminal.value.get("reason") != "completed"
        )
    )

    def _promote_terminal_unit(unit):
        if not terminal_non_completed or unit.state != "observed":
            return unit
        if (ref.provider == "dsh"
                and unit.parts.get("input_tokens") is not None
                and unit.parts.get("output_tokens") is not None
                and unit.parts.get("total_tokens") is not None):
            return replace(unit, state="settled")
        if ref.provider == "kimi" and len(unit.lines) >= 2:
            return replace(unit, state="settled")
        return unit

    values = [
        qualified_unit(stream, pointer.encoding, pointer.source_id, _promote_terminal_unit(unit), ref)
        for unit in original.units
    ]
    if ref.provider == "dsh" and (not terminal or (not original.complete and original.terminal is None)):
        values = [replace(value, state="observed") if value.state in ("partial", "settled") else value for value in values]

    late_values = []
    if late_units:
        with state.read() as db:
            known = {known[0] for known in db.execute("SELECT unit_key FROM usage_ledger WHERE stream=? AND kind='unit'", (stream,))}
        late_values = [qualified_unit(stream, pointer.encoding, source_id, unit, owner)
                       for owner, source_id, unit in late_units if f"unit:{fingerprint(unit.key)}" not in known]
    more = len(late_values) > _MAX_LATE_UNITS
    complete = terminal and original.complete and not more
    scan_status = (
        "settled" if complete
        else "partial" if values
        else "unknown" if (terminal_non_completed and not more)
        else "pending"
    )
    scan_reason = (
        "verified_native_log" if values
        else "native_turn_incomplete" if (terminal_non_completed and not more)
        else "native_usage_pending"
    )
    scan = scan_row(scan_status, scan_reason, more=more, terminal_native=(terminal_non_completed and not more))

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
                    if exc.code != "stale" or is_terminal_state_error(exc):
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


# Providers whose normalization reads bound turn configuration (`model`, `service_tier`).
_CONFIG_NORMALIZED_PROVIDERS = frozenset(("codex", "agy", "grok"))

# Older Kimi turns may contain both an ACP aggregate and the bound journal.
_ELIGIBLE = """
    l.state != 'not_applicable' AND NOT (
        o.provider IS 'kimi' AND l.source_kind='acp_prompt_usage' AND EXISTS (
            SELECT 1 FROM usage_ledger journal WHERE journal.op=l.op AND journal.kind='unit'
            AND journal.source_kind='kimi-wire' AND journal.state != 'not_applicable'
        )
    )
"""


def _dimensions(info, legacy):
    if "billing_dimensions" in info:
        return info["billing_dimensions"]
    if "dimensions" in info:
        return info["dimensions"]
    return load_json(legacy.get("billing_dimensions_json") or "{}")


def _evidence(row, provider, parts, info, legacy, config) -> PricingEvidence:
    return normalize(provider, row["model"], row["native_us"], info.get("time_basis", legacy.get("time_basis")),
                     parts, _dimensions(info, legacy), source_kind=row["source_kind"], state=row["state"],
                     issues=("provider_mismatch",) if info.get("provider") not in (None, provider) else (),
                     config=config, binding={"operation_id": row["operation_id"], "connection_id": row["connection_id"]})


def _scan_gap(row):
    if row["state"] == "settled":
        return False
    raw = row["basis"]
    if "complete" not in raw and "not_sent" not in raw:
        return True
    basis = load_json(raw)
    return basis.get("evidence", basis).get("native_state") not in ("complete", "not_sent")


def _frozen_channel_ops(db, provider=None, *, op_ids=None) -> set[int]:
    """Operations (optionally filtered by ``provider`` or ``op_ids``) with a frozen channel tag."""
    if op_ids is not None:
        ids = sorted(set(op_ids))
        if not ids:
            return set()
        found: set[int] = set()
        for idx in range(0, len(ids), 500):
            chunk = ids[idx:idx + 500]
            placeholders = ",".join("?" * len(chunk))
            found.update(
                row[0] for row in db.execute(f"""
                    SELECT DISTINCT op
                    FROM usage_ledger
                    WHERE op IN ({placeholders}) AND kind IN ('unit','scan')
                      AND instr(basis, 'api_channel_tag') > 0
                      AND json_extract(basis, '$.evidence.pricing.api_channel_tag') IS NOT NULL
                """, chunk)
            )
        return found
    if provider is None:
        return {
            row[0] for row in db.execute("""
                SELECT DISTINCT op
                FROM usage_ledger
                WHERE op IS NOT NULL AND kind IN ('unit','scan')
                  AND instr(basis, 'api_channel_tag') > 0
                  AND json_extract(basis, '$.evidence.pricing.api_channel_tag') IS NOT NULL
            """)
        }
    return {
        row[0] for row in db.execute("""
            SELECT DISTINCT l.op
            FROM operation o
            JOIN usage_ledger l ON l.op = o.id AND l.kind IN ('unit','scan')
            WHERE o.provider = ?
              AND instr(l.basis, 'api_channel_tag') > 0
              AND json_extract(l.basis, '$.evidence.pricing.api_channel_tag') IS NOT NULL
        """, (provider,))
    }


def _emit_cost_row(
    db, provider, pricing, row, *, selection, config, windows,
    detailed, policy, claims, tariff_cache, price_cache,
    budget_fast=False,
):
    from decimal import Decimal
    from chancery.usage.cash import _dec, resolve_cash_contribution
    from chancery.usage.pricing import product

    stamp = row["native_us"]
    if row["kind"] == "scan":
        if _scan_gap(row):
            gap_meta = None
            if detailed:
                gap_meta = {
                    "cost_usd": None, "cash_cost_cny": None, "unknown_limits": ["incomplete_coverage"],
                    "op_id": row["operation_id"], "op_pk": row["op"],
                    "op_active": bool(row["op_active"]) if row["op_active"] is not None else False,
                    "gap_kind": "scan",
                }
            bound_us = row["terminal_us"] if row["terminal_us"] is not None else row["accepted_us"]
            return stamp if stamp is not None else bound_us, gap_meta, ()
        return None
    if row["op"] is None:
        row_windows = windows
    elif stamp is None:
        bound_us = row["terminal_us"] if row["terminal_us"] is not None else row["accepted_us"]
        bound_iso = timestamp(bound_us) if bound_us is not None else None
        row_windows = ({"since": bound_iso, "until": bound_iso},) if bound_iso else ()
    else:
        row_windows = ()
    if detailed and budget_fast and row["state"] == "settled" and stamp is not None:
        prefs = getattr(pricing, "preferences", None)
        if not getattr(prefs, "simulated", False) and '"pricing"' in row["basis"]:
            raw_basis = load_trusted_json(row["basis"])
            ev_info = raw_basis.get("evidence")
            frozen = ev_info.get("pricing") if type(ev_info) is dict else None
            raw_model = row["model"]
            if (type(frozen) is dict and frozen.get("v") == 1 and frozen.get("status") == "settled"
                    and ev_info.get("provider") in (None, provider)
                    and (raw_model is not None or provider not in _CONFIG_NORMALIZED_PROVIDERS)
                    and pricing.frozen_table and pricing.frozen_calendar
                    and frozen.get("price_version") == pricing.versions["price_table"]["version"]
                    and frozen.get("calendar_version") == pricing.versions["calendar"]["version"]):
                cny = _dec(frozen.get("cash_cost_cny"))
                usd = _dec(frozen.get("cash_cost_usd"))
                if cny is not None or usd is not None:
                    off = _dec(frozen.get("official_cost_usd"))
                    if off is not None:
                        mult, _ = pricing._resolve_multiplier(provider, raw_model)
                        adj = off if (mult == 1 and mult.as_tuple().exponent == 0) else product(off, mult)
                    else:
                        adj = None
                    f_mult = _dec(frozen.get("multiplier"))
                    f_fx = _dec(frozen.get("accounting_fx"))
                    quote = {
                        "cost_usd": off,
                        "adjusted_cost_usd": adj,
                        "cash_currency": str(frozen.get("cash_currency") or ("CNY" if cny is not None else "USD")),
                        "cash_cost_cny": cny,
                        "cash_cost_usd": usd,
                        "api_channel_tag": frozen.get("api_channel_tag"),
                        "channel_display_name": frozen.get("channel_display_name"),
                        "channel_kind": frozen.get("channel_kind"),
                        "pricing_mode": frozen.get("pricing_mode"),
                        "cash_multiplier": format(f_mult, "f") if f_mult is not None else None,
                        "accounting_fx": format(f_fx, "f") if f_fx is not None else None,
                        "cash_status": "settled",
                        "cash_provenance": "frozen_unit",
                        "ledger_state": row["state"],
                        "ledger_conflict": False,
                        "op_id": row["operation_id"],
                        "op_pk": row["op"],
                        "op_active": bool(row["op_active"]) if row["op_active"] is not None else False,
                        "raw_model": raw_model,
                    }
                    return stamp, quote, windows if row["op"] is None else ()
    if budget_fast:
        parts = load_trusted_json(row["parts"])
        basis = load_trusted_json(row["basis"])
        ev_info = basis.get("evidence", {})
        if basis.get("v") == 3 and type(ev_info) is dict and "provider" not in ev_info:
            ev_info = {**ev_info, "provider": provider}
        legacy_info = basis.get("legacy", {})
    else:
        parts = load_json(row["parts"])
        basis = read_usage_basis(row["basis"], parts, row["turn_id"], provider)
        ev_info = basis.get("evidence", {})
        legacy_info = basis.get("legacy", {})
    evidence = _evidence(row, provider, parts, ev_info, legacy_info, config)
    if detailed:
        prefs = getattr(pricing, "preferences", None)
        simulated_cli = bool(getattr(prefs, "simulated", False))
        frozen = ev_info.get("pricing") if isinstance(ev_info, dict) else None
        use_cash = not simulated_cli and (
            policy is not None
            or isinstance(frozen, dict)
            or isinstance((selection or {}).get("api_channel"), dict)
            or row["state"] == "conflict"
        )
        quote = evidence.quote(pricing, compact=budget_fast)
        if use_cash:
            cq = resolve_cash_contribution(
                db, pricing, evidence=evidence, evidence_info=ev_info, selection=selection,
                policy=policy, claims=claims, tariff_cache=tariff_cache, price_cache=price_cache,
                ledger_state=row["state"], operation_id=row["operation_id"], base_quote=quote,
                compact=budget_fast,
            )
            if budget_fast:
                quote = {
                    "cost_usd": None if cq.status == "unpriced" else quote.get("_cost_usd_dec"),
                    "adjusted_cost_usd": quote.get("_adjusted_cost_usd_dec"),
                    "unknown_limits": (
                        list(dict.fromkeys((*quote.get("unknown_limits", ()), *cq.reasons)))
                        if cq.status == "unpriced" else quote.get("unknown_limits", ())
                    ),
                    "cash_currency": cq.cash_currency,
                    "cash_cost_cny": cq.cash_cny,
                    "cash_cost_usd": cq.cash_usd,
                    "api_channel_tag": cq.channel_tag,
                    "channel_display_name": cq.channel_display_name,
                    "channel_kind": cq.channel_kind,
                    "pricing_mode": cq.pricing_mode,
                    "cash_multiplier": format(cq.multiplier, "f") if cq.multiplier is not None else None,
                    "cash_status": cq.status,
                    "cash_provenance": cq.provenance,
                    "ledger_state": row["state"],
                    "ledger_conflict": row["state"] == "conflict",
                    "op_id": row["operation_id"],
                    "op_pk": row["op"],
                    "op_active": bool(row["op_active"]) if row["op_active"] is not None else False,
                    "raw_model": evidence.raw_model,
                }
            else:
                quote = {
                    **quote,
                    "cash_currency": cq.cash_currency,
                    "cash_cost_cny": format(cq.cash_cny, "f") if cq.cash_cny is not None else None,
                    "cash_cost_usd": format(cq.cash_usd, "f") if cq.cash_usd is not None else None,
                    "api_channel_tag": cq.channel_tag,
                    "channel_display_name": cq.channel_display_name,
                    "channel_kind": cq.channel_kind,
                    "pricing_mode": cq.pricing_mode,
                    "cash_multiplier": format(cq.multiplier, "f") if cq.multiplier is not None else None,
                    "accounting_fx": format(cq.accounting_fx, "f") if cq.accounting_fx is not None else None,
                    "cash_status": cq.status,
                    "cash_provenance": cq.provenance,
                    "ledger_state": row["state"],
                    "ledger_conflict": row["state"] == "conflict",
                    "op_id": row["operation_id"],
                    "op_pk": row["op"],
                    "op_active": bool(row["op_active"]) if row["op_active"] is not None else False,
                    "raw_model": evidence.raw_model,
                }
                if cq.status == "unpriced":
                    quote["cost_usd"] = None
                    quote["unknown_limits"] = list(dict.fromkeys((*quote.get("unknown_limits", ()), *cq.reasons)))
        else:
            if budget_fast:
                quote = {
                    "cost_usd": quote.get("_cost_usd_dec"),
                    "adjusted_cost_usd": quote.get("_adjusted_cost_usd_dec"),
                    "unknown_limits": quote.get("unknown_limits", ()),
                    "ledger_state": row["state"],
                    "ledger_conflict": row["state"] == "conflict",
                    "op_id": row["operation_id"],
                    "op_pk": row["op"],
                    "op_active": bool(row["op_active"]) if row["op_active"] is not None else False,
                    "raw_model": evidence.raw_model,
                }
            else:
                quote = {
                    **quote,
                    "ledger_state": row["state"],
                    "ledger_conflict": row["state"] == "conflict",
                    "op_id": row["operation_id"],
                    "op_pk": row["op"],
                    "op_active": bool(row["op_active"]) if row["op_active"] is not None else False,
                    "raw_model": evidence.raw_model,
                }
        return stamp, quote, row_windows
    quote = evidence.quote(pricing, compact=True)
    return stamp, quote["cost_usd"], row_windows


def provider_cost_rows(db, provider, pricing, since_us, until_us, *, detailed=False, policy=None,
                       payg_only=False, selection_cache=None, budget_fast=False):
    """Stream each selected contribution once. Keep independent scan and selection gaps."""
    from chancery.agents.api_channels import read_all_claims
    from chancery.agents.provider_bindings import resolve_operation_billing

    selected, scopes = _selection(db, {"provider": provider}, preloaded=selection_cache)
    for info, _, _, _ in scopes:
        if not payg_only or resolve_operation_billing(provider, evidence_info=info) == "payg":
            yield None, None, (info.get("scope", {}),)
    claims = read_all_claims(db, provider)
    tariff_cache: dict = {}
    price_cache: dict = {}

    kimi_filter = """
        AND NOT (
            l.source_kind='acp_prompt_usage' AND EXISTS (
                SELECT 1 FROM usage_ledger journal WHERE journal.op=l.op AND journal.kind='unit'
                AND journal.source_kind='kimi-wire' AND journal.state != 'not_applicable'
            )
        )
    """ if provider == "kimi" else ""
    bound_rows = db.execute(f"""
        SELECT l.stream,l.unit_key,l.kind,l.op,l.source_kind,l.state,l.model,l.native_us,l.parts,l.basis,
               o.accepted_us,o.operation_id,o.active AS op_active,b.turn_id,b.connection_id,b.terminal_us
        FROM operation o
        JOIN usage_ledger l ON l.op=o.id AND l.kind IN ('unit','scan')
        LEFT JOIN turn b ON b.op=o.id
        WHERE o.provider=? AND l.state != 'not_applicable'{kimi_filter}
          AND (
              (l.native_us IS NOT NULL AND l.native_us BETWEEN ? AND ?)
              OR (l.native_us IS NULL AND COALESCE(b.terminal_us, o.accepted_us) BETWEEN ? AND ?)
          )
    """, (provider, since_us, until_us, since_us, until_us)).fetchall()

    if bound_rows:
        op_ids = sorted({row["op"] for row in bound_rows})
        needs_config = provider in _CONFIG_NORMALIZED_PROVIDERS
        op_selection: dict[int, dict | None] = {}
        op_config: dict[int, dict | None] = {}
        op_eligible: set[int] = set()
        need_frozen_check: list[tuple[int, dict | None, object]] = []
        for idx in range(0, len(op_ids), 500):
            chunk = op_ids[idx:idx + 500]
            placeholders = ",".join("?" * len(chunk))
            if needs_config:
                meta_sql = f"""
                    SELECT o.id,o.operation_id,o.selection,b.connection_id,b.config
                    FROM operation o LEFT JOIN turn b ON b.op=o.id
                    WHERE o.id IN ({placeholders})
                """
            else:
                meta_sql = f"SELECT o.id,o.selection FROM operation o WHERE o.id IN ({placeholders})"
            _parse_sel = load_trusted_json if budget_fast else load_json
            for mrow in db.execute(meta_sql, chunk):
                op_pk = mrow["id"]
                sel = _parse_sel(mrow["selection"]) if mrow["selection"] else None
                mode_no = resolve_operation_billing(provider, sel, has_frozen_channel=False)
                mode_yes = resolve_operation_billing(provider, sel, has_frozen_channel=True)
                if mode_no != mode_yes:
                    need_frozen_check.append((op_pk, sel, mrow))
                else:
                    if mode_no == "unknown" or (payg_only and mode_no != "payg"):
                        continue
                    op_eligible.add(op_pk)
                    op_selection[op_pk] = sel
                    if needs_config:
                        op_config[op_pk] = read_turn_config(
                            mrow["config"], mrow["selection"], mrow["operation_id"], mrow["connection_id"],
                        )
        if need_frozen_check:
            need_ids = {item[0] for item in need_frozen_check}
            seen_frozen_ops: set[int] = set()
            for row in bound_rows:
                op_pk = row["op"]
                if op_pk in need_ids and op_pk not in seen_frozen_ops and "api_channel_tag" in row["basis"]:
                    ev = load_json(row["basis"]).get("evidence")
                    pr = ev.get("pricing") if type(ev) is dict else None
                    if type(pr) is dict and pr.get("api_channel_tag") is not None:
                        seen_frozen_ops.add(op_pk)
            unresolved = [op_pk for op_pk in need_ids if op_pk not in seen_frozen_ops]
            db_frozen = seen_frozen_ops | (_frozen_channel_ops(db, provider, op_ids=unresolved) if unresolved else set())
            for op_pk, sel, mrow in need_frozen_check:
                mode = resolve_operation_billing(provider, sel, has_frozen_channel=(op_pk in db_frozen))
                if mode == "unknown" or (payg_only and mode != "payg"):
                    continue
                op_eligible.add(op_pk)
                op_selection[op_pk] = sel
                if needs_config:
                    op_config[op_pk] = read_turn_config(
                        mrow["config"], mrow["selection"], mrow["operation_id"], mrow["connection_id"],
                    )
        for row in bound_rows:
            op_pk = row["op"]
            if op_pk not in op_eligible:
                continue
            emitted = _emit_cost_row(
                db, provider, pricing, row,
                selection=op_selection[op_pk],
                config=op_config.get(op_pk),
                windows=(),
                detailed=detailed, policy=policy, claims=claims,
                tariff_cache=tariff_cache, price_cache=price_cache,
                budget_fast=budget_fast,
            )
            if emitted is not None:
                yield emitted

    if selected:
        unbound_mode = resolve_operation_billing(provider, None, has_frozen_channel=False)
        if unbound_mode != "unknown":
            unbound_rows = db.execute("""
                SELECT l.stream,l.unit_key,l.kind,l.op,l.source_kind,l.state,l.model,l.native_us,l.parts,l.basis,
                       NULL AS accepted_us,NULL AS operation_id,NULL AS op_active,
                       NULL AS turn_id,NULL AS connection_id,NULL AS terminal_us
                FROM usage_ledger l
                WHERE l.op IS NULL AND l.kind='unit' AND l.state != 'not_applicable'
                  AND (l.native_us IS NULL OR l.native_us BETWEEN ? AND ?)
            """, (since_us, until_us)).fetchall()
            for row in unbound_rows:
                windows = [info.get("scope", {}) for info in selected.get((row["stream"], row["unit_key"]), ())]
                if not windows:
                    continue
                if payg_only:
                    parts = load_json(row["parts"])
                    ev_info = read_usage_basis(row["basis"], parts, None, provider).get("evidence", {})
                    if resolve_operation_billing(provider, None, ev_info) != "payg":
                        continue
                emitted = _emit_cost_row(
                    db, provider, pricing, row,
                    selection=None, config=None, windows=windows,
                    detailed=detailed, policy=policy, claims=claims,
                    tariff_cache=tariff_cache, price_cache=price_cache,
                    budget_fast=budget_fast,
                )
                if emitted is not None:
                    yield emitted


def preload_selection_context(db):
    """Load callee threads and scope records once for reuse across multiple providers."""
    return callee_threads(db), list(_ledger_scopes(db))


def _selection(db, scope, *, preloaded=None):
    selected, scopes = defaultdict(list), []
    completed = set()
    threads, ledger_scopes = preloaded if preloaded is not None else (callee_threads(db), _ledger_scopes(db))
    for info, state, members in ledger_scopes:
        if (state == "not_applicable" or is_callee_import(info, threads) or scope.get("provider") not in (None, info.get("provider"))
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

    return selected, [item for item in scopes if not item[2] or item[3] not in completed]


def ledger_entries(db, scope, pricing, *, policy=None):
    """Read and price the selected units and no-task caller scopes."""
    selected, scopes = _selection(db, scope)
    bounds = tuple(utc_microseconds(instant(scope[key])) if scope.get(key) else default
                   for key, default in (("since", -(2**63)), ("until", 2**63 - 1)))
    records, scans, sources, by_project = [], [], {}, defaultdict(list)
    config_cache: dict[int, dict] = {}
    selection_cache: dict[int, dict | None] = {}
    attribution_cache: dict[int, dict] = {}
    tariff_cache: dict = {}
    price_cache: dict = {}
    claims_cache: dict[str, list[dict]] = {}
    for row in db.execute(f"""
        WITH ledger AS (
            SELECT * FROM usage_ledger WHERE kind IN ('unit','scan') AND native_us IS NOT NULL AND native_us BETWEEN ? AND ?
            UNION ALL
            SELECT * FROM usage_ledger WHERE kind IN ('unit','scan') AND native_us IS NULL
        )
        SELECT l.*,t.task_id,t.project_key,o.operation_id,o.provider,o.selection,b.turn_id,b.connection_id,
               b.binding,b.native_scope,b.owner_epoch AS turn_epoch,b.prompt_seq,b.config,b.attribution,o.business,
               o.accepted_us,b.terminal_us
        FROM ledger l LEFT JOIN operation o ON o.id=l.op LEFT JOIN task t ON (t.id,t.provider)=(o.task,o.provider)
        LEFT JOIN turn b ON b.op=o.id
        WHERE {_ELIGIBLE}
          AND (l.native_us IS NOT NULL OR l.op IS NULL OR COALESCE(b.terminal_us, o.accepted_us) BETWEEN ? AND ?)
        ORDER BY l.id
    """, (*bounds, *bounds)):
        stored_parts = load_json(row["parts"])
        basis = read_usage_basis(row["basis"], stored_parts, row["turn_id"], row["provider"])
        info = basis.get("evidence", {})
        legacy = basis.get("legacy", {})
        provider = row["provider"] or info.get("provider") or PROVIDERS.get(row["source_kind"])
        windows = selected[row["stream"], row["unit_key"]]
        projects = {ref.get("project") for ref in windows}
        if row["project_key"] is not None:
            projects.add(row["project_key"])
        if (scope.get("provider") not in (None, provider)
                or scope.get("task_id") not in (None, row["task_id"])
                or scope.get("turn_id") not in (None, row["turn_id"])
                or scope.get("project") is not None and scope["project"] not in projects
                or row["operation_id"] is None and not windows):
            continue
        op_pk = row["op"]
        if op_pk is not None:
            if op_pk not in config_cache:
                parsed_cfg = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
                if row["config"] is not None and isinstance(parsed_cfg.get("effective"), dict):
                    parsed_cfg["effective"].pop("program", None)
                config_cache[op_pk] = parsed_cfg
            config = config_cache[op_pk]
        else:
            config = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
        evidence = _evidence(row, provider, stored_parts, info, legacy, config)
        date = timestamp(evidence.occurred_us)
        parts = {} if row["state"] == "conflict" else dict(evidence.parts)
        # Keep the native Codex report shape. Pricing exposes the normalized partition.
        if provider == "codex" and "cached_input_tokens" in stored_parts and "cache_read_tokens" in parts:
            parts["cached_input_tokens"] = parts.pop("cache_read_tokens")
            if "uncached_input_tokens" not in stored_parts:
                parts.pop("uncached_input_tokens", None)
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
                     model=evidence.raw_model, native_at=date, time_basis=evidence.time_basis, token_components=parts,
                     raw_token_components=stored_parts, dimension_sources=dict(evidence.dimension_sources),
                     native_unit_key=row["unit_key"], total_tokens=counted if verified_total else None,
                     reported_settled_tokens=counted, source_refs=[info["source_ref"]] if info.get("source_ref") else [],
                     unknown_limits=reasons)
        if row["config"] is not None:
            if op_pk is not None:
                if op_pk not in attribution_cache:
                    attribution_cache[op_pk] = load_json(row["attribution"])
                attribution = attribution_cache[op_pk]
            else:
                attribution = load_json(row["attribution"])
            entry.update(turn_configuration={**config, **configuration_binding(row)},
                         answer_attribution=attribution, final=attribution.get("final") is True,
                         business_outcome=row["business"])
        if row["kind"] == "scan":
            if _scan_gap(row):
                scans.append(entry)
            continue
        if provider == "dsh":
            entry["native_format_version"] = evidence.dimensions.get("native_format_version")
        quote = evidence.quote(pricing)
        if op_pk is not None:
            if op_pk not in selection_cache:
                selection_cache[op_pk] = load_json(row["selection"]) if row["selection"] else None
            selection = selection_cache[op_pk]
        else:
            selection = load_json(row["selection"]) if row["selection"] else None
        prefs = getattr(pricing, "preferences", None)
        simulated_cli = bool(getattr(prefs, "simulated", False))
        if not simulated_cli and isinstance(quote, dict) and (
            isinstance((info or {}).get("pricing"), dict)
            or isinstance((selection or {}).get("api_channel"), dict)
            or (policy is not None and provider in getattr(policy, "api_channels", ()))
            or row["state"] == "conflict"
        ):
            from chancery.agents.api_channels import read_all_claims
            from chancery.usage.cash import resolve_cash_contribution

            if provider not in claims_cache:
                claims_cache[provider] = read_all_claims(db, provider)
            cq = resolve_cash_contribution(
                db, pricing, evidence=evidence, evidence_info=info, selection=selection, policy=policy,
                claims=claims_cache[provider], tariff_cache=tariff_cache, price_cache=price_cache,
                ledger_state=row["state"], operation_id=row["operation_id"], base_quote=quote,
            )
            if cq.channel_tag:
                entry["api_channel"] = cq.channel_tag
            quote = {
                **quote,
                "api_channel_tag": cq.channel_tag,
                "channel_display_name": cq.channel_display_name,
                "channel_kind": cq.channel_kind,
                "pricing_mode": cq.pricing_mode,
                **({"cash_cost_cny": format(cq.cash_cny, "f")} if cq.cash_cny is not None else {}),
                **({"cash_cost_usd": format(cq.cash_usd, "f")} if cq.cash_usd is not None else {}),
                **({"accounting_fx": format(cq.accounting_fx, "f")} if cq.accounting_fx is not None else {}),
            }
            if cq.cash_cny is not None and quote.get("display_currency") == "CNY":
                quote["reported_display_cost"] = format(cq.cash_cny, "f")
                quote["display_cost"] = format(cq.cash_cny, "f") if quote.get("cost_usd") is not None else None
        entry["pricing"] = quote
        records.append(entry)
        for project in projects - {None}:
            by_project[project].append(entry)
        for source in entry["source_refs"]:
            sources[fingerprint(source)] = {"source_kind": row["source_kind"], **source}
    pending = [{"provider": info.get("provider"), "project": info.get("project"), "scope": info.get("scope", {}),
                "state": state, "total_tokens": None, "unknown_limits": info.get("reason", [])}
               for info, state, _, _ in scopes]
    # An open DSH journal has a verified token frontier even while monetary
    # settlement is pending. Preserve the scan itself for coverage reporting.
    observed = {r["operation_id"] for r in records if r["provider"] == "dsh" and r["state"] == "observed"
                and r["total_tokens"] is not None}
    for scan in scans:
        if scan["operation_id"] in observed:
            scan["monetary_gap_only"] = True
        pending.append(scan)
    return records, pending, sources, by_project
