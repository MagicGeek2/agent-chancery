"""Read bound ACP journals without making a retained usage file."""

from contextlib import ExitStack
from hashlib import sha256
import os
from pathlib import Path
import time

from chancery.common import fingerprint
from chancery.state.modeb_projection import (
    TurnProjection, native_binding, ref_for, select_operation, sent_prompt_sha, turn_model, turn_record,
)
from chancery.state.modeb_schema import dump_json, load_json
from chancery.state.modeb_store import ModeBError, read_turn_config, read_usage_basis
from chancery.state.modeb_usage import pending_usage, qualified_unit, usage_stream
from chancery.state.transcript import (
    SourceRef, SourceUnavailable, _SOURCE_BYTES, _SOURCE_HEADER_BYTES, _native_directory, _open_native,
    _strict_range,
)
from chancery.text import contains_credentials

from .native import dsh_log_name, dsh_session, scan_native
from .source import MissingZstd, as_dict, decode_zstd, token_text


_KIND = {"kimi": "kimi-wire", "dsh": "dsh-v4"}
_RETRY_US = 30_000_000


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


def _bound_ranges(ref, native, workspace, slots, through):
    root = Path(native.home)
    if not root.is_absolute():
        raise SourceUnavailable("access_denied")
    kind = _KIND[ref.provider]
    selected = []
    missing_zstd = False
    for path in _paths(ref.provider, root, workspace, native.session_id):
        try:
            with ExitStack() as stack:
                fd, size = _open_native(root, path, stack)
                if size > _SOURCE_BYTES:
                    continue
                raw = (_dsh_log_bytes(fd, size) if ref.provider == "dsh" and path.endswith((".zst", ".zstd")) else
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
            if turn.terminal is None:
                continue
            start = turn.start.offset
            end = log.turns[native.prompt_seq].start.offset if len(log.turns) > native.prompt_seq else verified
            interval = raw[start:end]
            pointer = SourceRef(
                ref.provider, source_alias(ref.provider, native.home), path,
                dump_json([native.session_id, turn.turn, turn.prompt]), native.connection_id, native.owner_epoch,
                ref.turn_id, start, len(interval), sha256(interval).hexdigest(), kind, 1, max(through, 1),
            )
            selected.append((pointer, turn))
        except SourceUnavailable as exc:
            missing_zstd |= exc.reason == "unknown_missing_zstd"
        except (OSError, ValueError):
            continue
    if not selected:
        raise SourceUnavailable("unknown_missing_zstd" if missing_zstd else "no_native_source")
    if len({(p.range_sha256, p.source_id) for p, _ in selected}) != 1:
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


def collect_original(state, due, *, now_us):
    """Resolve the session prefix and persist one verified source/settlement barrier."""
    ref = ref_for(due)
    with state.read() as db:
        row = select_operation(db, ref.task_id, operation_id=ref.operation_id)
        turn = turn_record(db, ref)
        if turn is None or turn["terminal_kind"] is None:
            return
        native = native_binding(turn)
        slots = _prompt_slots(db, ref, native.prompt_seq)
    projection = TurnProjection(state, ref, native)
    stream = usage_stream(ref.provider, native.home, native.session_id)
    with state.read() as db:
        current = db.execute("""
            SELECT state,revision FROM usage_ledger WHERE stream=? AND unit_key=?
        """, (stream, f"scan:{ref.turn_id}")).fetchone()
    if current is None or current["state"] not in ("pending", "partial"):
        return
    revision = current["revision"] + 1
    try:
        pointer, original = _bound_ranges(ref, native, row["workspace"], slots, projection.durable)
    except (SourceUnavailable, OSError, ValueError) as exc:
        reason = exc.reason if isinstance(exc, SourceUnavailable) else "no_native_source"
        with state.write(task=ref, expected_revision=row["revision"]) as tx:
            tx.apply_usage(pending_usage(ref, stream, state="unknown" if revision >= 3 else "pending",
                                         revision=revision, reason=reason,
                                         next_due_us=now_us+_RETRY_US if revision < 3 else None))
        return
    projection.summary.set_source(pointer)
    scan = pending_usage(ref, stream, state="settled" if original.complete else "partial" if original.units else "pending",
                         revision=revision, reason="verified_native_log" if original.units else "native_usage_pending",
                         next_due_us=now_us+_RETRY_US if not original.complete and revision < 3 else None)
    for unit in original.units:
        # The source interval may extend on retry while the unit's own byte
        # commitment remains stable. Use its own row identity and revision.
        value = qualified_unit(stream, pointer.encoding, pointer.source_id, unit, ref)
        projection.observe_usage(value)
    def settle(tx, _summary):
        tx.apply_usage(scan)
        if original.units:
            state.notification_store.publish_event(tx, ref, "usage_settlement", str(revision),
                                                   {"state": scan.state})
    projection.barrier(command=settle, expected_revision=row["revision"])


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


def ledger_entries(db, scope, pricing):
    """Read and price the selected units and no-task caller scopes."""
    from collections import defaultdict
    from datetime import UTC, datetime

    aliases = {"total": "total_tokens", "input": "input_tokens", "output": "output_tokens",
               "cache_read": "cache_read_tokens", "cache_write": "cache_write_tokens",
               "cache_read_input_tokens": "cache_read_tokens", "cache_write_input_tokens": "cache_write_tokens",
               "cached_input": "cached_input_tokens", "reasoning": "reasoning_output_tokens",
               "reasoning_tokens": "reasoning_output_tokens"}
    selected, pending = defaultdict(list), []
    for row in db.execute("SELECT stream,unit_key,state,basis FROM usage_ledger WHERE kind='scope' ORDER BY id"):
        info = load_json(row["basis"])["evidence"]
        if (scope.get("provider") not in (None, info.get("provider"))
                or scope.get("project") not in (None, info.get("project"))
                or scope.get("task_id") is not None or scope.get("turn_id") is not None):
            continue
        window = info.get("scope", {})
        if (scope.get("since") and window.get("until") and window["until"] < scope["since"]
                or scope.get("until") and window.get("since") and window["since"] > scope["until"]):
            continue
        for key in info["selected"]:
            selected[row["stream"], key].append(info)
        if row["state"] != "settled" or not info["selected"]:
            pending.append({"provider": info.get("provider"), "project": info.get("project"), "scope": window,
                            "state": row["state"], "total_tokens": None, "unknown_limits": info.get("reason", [])})

    records, scans, sources, by_project = [], [], {}, defaultdict(list)
    settled_operations = set()
    for row in db.execute("""
        SELECT l.*,t.task_id,t.project_key,o.operation_id,o.provider,o.selection,b.turn_id,b.connection_id,
               b.config,b.attribution,o.business
        FROM usage_ledger l LEFT JOIN operation o ON o.id=l.op LEFT JOIN task t ON (t.id,t.provider)=(o.task,o.provider)
        LEFT JOIN turn b ON b.op=o.id WHERE l.kind IN ('unit','scan') ORDER BY l.id
    """):
        stored_parts = load_json(row["parts"])
        basis = read_usage_basis(row["basis"], stored_parts, row["turn_id"], row["provider"])
        info = basis.get("evidence", {})
        provider = row["provider"] or info.get("provider")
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
        model, timestamp, time_basis = row["model"], row["native_us"], info.get("time_basis")
        if provider == "codex" and row["kind"] == "unit":
            observed_model = turn_model(config)
            model = model or observed_model.get("value")
            if timestamp is None and type(observed_model.get("observed_us")) is int:
                timestamp, time_basis = observed_model["observed_us"], "codex_config_observed"
        date = datetime.fromtimestamp(timestamp / 1_000_000, UTC).isoformat() if timestamp is not None else None
        if date and (scope.get("since") and date < scope["since"] or scope.get("until") and date > scope["until"]):
            continue
        parts = {aliases.get(name, name): amount for name, amount in stored_parts.items()}
        if row["state"] == "conflict":
            parts = {}
        counted = parts.get("total_tokens")
        reasons = info.get("reason") or []
        reasons = [reasons] if isinstance(reasons, str) else list(reasons)
        if basis.get("conflict"):
            reasons.append(basis["conflict"])
        entry = {key: row[key] for key in ("task_id", "turn_id", "operation_id", "source_kind", "state")}
        entry.update(provider=provider, project=row["project_key"] or scope.get("project"),
                     model=model, native_at=date, time_basis=time_basis, token_components=parts,
                     native_unit_key=row["unit_key"], total_tokens=counted if row["state"] == "settled" else None,
                     reported_settled_tokens=counted, source_refs=[info["source_ref"]] if info.get("source_ref") else [],
                     unknown_limits=reasons)
        if row["config"] is not None:
            entry.update(turn_configuration=config,
                         answer_attribution=load_json(row["attribution"]),
                         business_outcome=row["business"])
        if row["kind"] == "scan":
            if row["state"] != "settled":
                scans.append(entry)
            continue
        entry["pricing"] = pricing.price(provider, model, date, parts, info.get("billing_dimensions", {}),
                                         time_basis=entry["time_basis"], issues=reasons if row["state"] == "conflict" else ())
        records.append(entry)
        if row["state"] == "settled" and counted is not None:
            settled_operations.add(row["operation_id"])
        for project in projects - {None}:
            by_project[project].append(entry)
        for source in entry["source_refs"]:
            sources[fingerprint(source)] = {"source_kind": row["source_kind"], **source}
    pending.extend(scan for scan in scans if scan["operation_id"] not in settled_operations)
    return records, pending, sources, by_project
