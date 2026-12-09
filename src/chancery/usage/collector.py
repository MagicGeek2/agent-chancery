"""Collect settlement from the native source bound to each persistent prompt."""

import hashlib
import logging
import os
import stat
from collections import defaultdict
from dataclasses import dataclass, fields, replace
from datetime import datetime, timedelta
from pathlib import Path
from threading import Event, Thread

from chancery.state.journal import JournalCorrupt, Member, validate_segment
from chancery.state.v026 import OperationRef
from chancery.state.write_batches import MAX_ROWS, encoded_size

from .ledger import PREFIX_MISMATCH, Binding, Prefix, Scan, claim_source, claimed, commit_batch, now, save_scans
from .native import agy_prompt_usage, dsh_log_name, dsh_reads_earlier_turn, dsh_session, parse_native, scan_native, start_ids
from .schema import AGY_RECHECK, ensure_usage_queue
from .source import (PREFIX_BLOCK, Batch, Line, MissingZstd, RetainedPrefix, Unit, as_dict, at_time, canonical,
                     decode_rows, decode_zstd, identity, load_json, prefix_digest, require, sha, token_text)


_LOG = logging.getLogger(__name__)
_KINDS = {"kimi": "kimi-wire", "dsh": "dsh-v4", "agy": "agy-acp"}
_AGY_TOTAL_MISSING = "agy prompt result has no valid totalTokens"
_BATCH = 32
_STARTUP_BATCH = 256
_SCAN_RETRY = 0.25
# Cross-process changes wake the subscription even with no scheduled scan.
_CROSS_PROCESS_POLL = None
# usage_input requires a prompt action. Keep incomplete markers queued for backfill.
_PENDING = """SELECT q.operation_id FROM usage_pending q
              WHERE EXISTS (SELECT 1 FROM action p WHERE p.operation_id=q.operation_id AND p.kind='prompt')
              ORDER BY q.notified_at,q.operation_id LIMIT ?"""
_HAS_PROMPT = "EXISTS (SELECT 1 FROM action p WHERE p.operation_id=s.operation_id AND p.kind='prompt')"
_RETRY = f"""SELECT s.operation_id FROM usage_scan s WHERE next_due_at<=? AND {_HAS_PROMPT}
             ORDER BY next_due_at,operation_id LIMIT ?"""
_NEXT_RETRY = f"""SELECT next_due_at FROM usage_scan s WHERE next_due_at IS NOT NULL AND {_HAS_PROMPT}
                  ORDER BY next_due_at LIMIT 1"""
_AGY_RETRY = f"""SELECT s.operation_id FROM usage_scan s CROSS JOIN operation o USING(operation_id)
                 WHERE {AGY_RECHECK} AND o.provider='agy' AND {_HAS_PROMPT} ORDER BY s.operation_id LIMIT ?"""
_DUE_INPUT = """SELECT i.*, s.detail_json FROM usage_input i LEFT JOIN usage_scan s USING(operation_id)
                WHERE i.operation_id IN (SELECT value FROM json_each(?)) ORDER BY i.notified_at,i.operation_id"""
_SLOTS = """SELECT r.*, o.prompt_text, o.prompt_sha256, p.phase AS send_state, a.home_ref,
                  a.owner_epoch, n.native_session_id, t.workspace, t.provider
            FROM turn r JOIN operation o USING(operation_id) JOIN task t ON t.task_id=r.task_id
            JOIN action p ON p.operation_id=r.operation_id AND p.kind='prompt'
            JOIN attachment a ON a.connection_id=r.connection_id
            JOIN native_session n ON n.session_key=r.session_key
            WHERE r.session_key=? AND r.session_prompt_seq>=? ORDER BY r.session_prompt_seq"""
_BOUND = """SELECT b.native_turn_json,b.native_prompt_json,b.turn_id FROM turn t
            CROSS JOIN usage_turn_binding b ON b.turn_id=t.turn_id
            WHERE t.session_key=? AND t.session_prompt_seq>=? AND b.source_id=?"""
_EVENTS = """WITH starts AS (
                SELECT r.seq, (SELECT q.seq FROM native_event q WHERE q.task_id=r.task_id
                AND q.connection_id=r.connection_id AND q.direction='out' AND q.rpc_id_json=r.rpc_id_json
                AND q.seq<r.seq ORDER BY q.seq DESC LIMIT 1) AS request_seq
                FROM native_event r WHERE r.task_id=:task AND r.seq IN (SELECT value FROM json_each(:starts))
            ), needed AS (
                SELECT seq FROM starts UNION SELECT request_seq FROM starts
                UNION SELECT value FROM json_each(:prompts)
            )
            SELECT e.*, m.file_rel, m.first_seq, m.byte_offset, m.byte_length, m.sha256, m.record_count,
                   starts.request_seq, a.home_ref, a.session_key, a.facts_json
            FROM needed JOIN native_event e ON e.task_id=:task AND e.seq=needed.seq
            JOIN native_member m ON e.task_id=m.task_id AND e.member_first_seq=m.first_seq
            LEFT JOIN starts ON starts.seq=e.seq LEFT JOIN attachment a ON a.connection_id=e.connection_id"""


def _scan(due, status, reasons=(), **references):
    attempts = load_json(due["detail_json"] or "{}").get("attempts", 0) + 1
    retry = status not in {"complete", "not_sent"}
    detail = {"attempts": attempts, "reasons": list(dict.fromkeys(reasons)),
              **{key: value for key, value in references.items() if value or key == "native_format_version"}}
    delay = min(30, 0.2 * 2 ** min(8, attempts - 1))
    return Scan(due["operation_id"], due["revision"], status, detail,
                at_time(now() + timedelta(seconds=delay)) if retry else None)


def _under(path, root):
    resolved = path.resolve()
    if resolved != path or not resolved.is_relative_to(root):
        raise ValueError("native source path leaves the original attachment or uses a symbolic link")
    return path


def _capture(path, home, store, verified):
    source = path.relative_to(home).as_posix()
    compressed = path.suffix in (".zstd", ".zst")
    prior = (verified.get("transport") or {}) if compressed else verified
    cutoff = 0
    digest = hashlib.sha256()
    # Recheck the actual bytes before reusing durable prefix blocks. A native log may
    # be replaced or truncated, so keep the returned snapshot independent of its inode.
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode):
            raise ValueError("native source is not a regular file")
        length = prior.get("bytes", 0)
        same_transport = not compressed or prior.get("source") == source
        if "blocks" in verified and 0 < length <= before.st_size and same_transport:
            remaining = length
            while remaining and (chunk := stream.read(min(remaining, PREFIX_BLOCK))):
                digest.update(chunk)
                remaining -= len(chunk)
            if not remaining and digest.hexdigest() == prior["sha256"]:
                cutoff = length
            else:
                stream.seek(0)
                digest = hashlib.sha256()
        tail = stream.read(before.st_size - cutoff)
        after = os.fstat(stream.fileno())
        if len(tail) + cutoff != before.st_size or any(
            getattr(before, key) != getattr(after, key) for key in ("st_size", "st_mtime_ns", "st_ctime_ns")
        ):
            raise ValueError("native source changed while capturing its bytes")
    transport = None
    if compressed:
        digest.update(tail)
        tail, complete = decode_zstd(tail, allow_partial=True) if tail else (b"", True)
        if complete:
            transport = {"source": source, "bytes": before.st_size, "sha256": digest.hexdigest()}
    return (RetainedPrefix(store, verified, tail) if cutoff else tail), source, transport, bool(cutoff)


def _snapshot(due, store, verified):
    home, root, workspace = (Path(due[name]) for name in ("home_ref", "log_root_ref", "workspace"))
    session = due["native_session_id"]
    if (not home.is_absolute() or not workspace.is_absolute() or not session
            or Path(session).name != session or session in {".", ".."} or root != home / "sessions"):
        raise ValueError("saved native source path does not identify the original attachment")
    _under(root, home)
    if due["provider"] == "kimi":
        suffix = "_" + sha(due["workspace"].encode())[:12]
        names = [entry for entry in root.iterdir() if entry.name.startswith("wd_") and entry.name.endswith(suffix)]
        if len(names) != 1:
            raise ValueError("Kimi workspace directory is missing or ambiguous")
        folder = _under(names[0] / session, root)
        state_path = _under(folder / "state.json", folder)
        state_raw, state_source, _, _ = _capture(state_path, home, store, {})
        require(as_dict(load_json(state_raw)).get("id") == session,
                "Kimi state.json does not prove the saved native session")
        wire = _under(folder / "agents/main/wire.jsonl", folder)
        return _capture(wire, home, store, verified), {
            "state_json_id": session, "state_json_path": state_source,
            "state_json_sha256": sha(state_raw),
        }

    project = "-" + due["workspace"].replace("/", "-") + "--"
    folder = _under(root / project / session, root)
    snapshots, failures = [], []
    for candidate in sorted(folder.glob("session*.jsonl*")):
        if not dsh_log_name(candidate.name):
            continue
        try:
            snapshot = _capture(_under(candidate, folder), home, store, verified)
            _source_header(due, snapshot[0])
        except (OSError, ValueError) as exc:
            failures.append(exc)
        else:
            snapshots.append(snapshot)
    if not snapshots:
        if failures:
            raise failures[0]
        raise ValueError("DSH session log is missing from the original attachment")
    length = verified.get("bytes", 0)

    def preference(snapshot):
        raw, _, _, anchored = snapshot
        extends_saved = anchored or bool(length and len(raw) >= length and prefix_digest(raw, length) == verified["sha256"])
        return extends_saved, len(raw)

    # Copies are alternative views of one original. Preserve a captured prefix when possible.
    return max(snapshots, key=preference), {}


def _source_header(due, raw):
    if due["provider"] == "kimi":
        return None
    rows, _ = decode_rows(raw[:raw.find(b"\n") + 1])
    require(rows, "DSH source lacks a readable session header")
    header, = rows
    doc = header.value
    require(dsh_session(doc) == due["native_session_id"], "DSH header does not prove the saved native session identity")
    require(doc.get("cwd", due["workspace"]) == due["workspace"], "DSH header workspace differs from the saved workspace")
    return header


class _JournalProof:
    def __init__(self, state, task, genesis, slots, *, include_terminals=False):
        starts = [proof.get("session_start_basis") for proof in (genesis, *(slot["proof"] for slot in slots))]
        sequences = [slot["proof"].get("outbound_seq") for slot in slots]
        if include_terminals:
            sequences.extend(slot["terminal_seq"] for slot in slots if slot["terminal_seq"] is not None)
        query = {"task": task, "starts": canonical([basis.get("seq") for basis in starts if isinstance(basis, dict)]),
                 "prompts": canonical(sequences)}
        with state.read() as db:
            self.events = {event["seq"]: event for event in db.execute(_EVENTS, query)}
        self.store, self.cache = state.store, {}

    def frame(self, event):
        ref, frame, _ = self.frame_and_bytes(event)
        return ref, frame

    def frame_and_bytes(self, event):
        member = Member(**{field.name: event[field.name] for field in fields(Member)})
        ref = member.ref(event)
        if member not in self.cache:
            validate_segment(member.task_id, member.file_rel)
            with (self.store / member.file_rel).open("rb") as stream:
                self.cache[member] = member.read_records(stream.fileno())
        record = self.cache[member][ref["member_ordinal"]]
        if event["member_ordinal"] != ref["member_ordinal"] or any(
            record.get(key) != event[key] for key in ("seq", "connection_id", "operation_id", "turn_id", "direction", "origin")
        ):
            raise ValueError("durable journal event does not match its projected identity")
        frame = load_json(record["raw"])
        if not isinstance(frame, dict) or canonical(frame.get("id")) != event["rpc_id_json"]:
            raise ValueError("durable journal frame has a different RPC identity")
        return ref, frame, record["raw"]


def _session_proof(journal, local, basis, *, genesis=None):
    response = journal.events[basis["seq"]]
    facts = load_json(response["facts_json"])
    method = facts.get("session_start_method")
    recovery = {"kimi": {"session/load"}, "dsh": {"session/resume"}, "agy": {"session/resume", "session/load"}}
    if method not in {"session/new", *recovery[local["provider"]]} or facts.get("session_start_basis") != basis:
        raise ValueError("unverified new/load/resume basis")
    # Retirement augments the attachment after the original session handshake.
    handshake = {key: value for key, value in facts.items() if key != "retirement"}
    if genesis is not None and (method != "session/new" or genesis != handshake
                                or any(response[key] != local[key] for key in ("home_ref", "session_key"))):
        raise ValueError("original session/new proof does not match the saved attachment")
    ref, reply = journal.frame(response)
    if (ref != basis or genesis is None and response["connection_id"] != local["connection_id"]
            or response["direction"] != "in" or response["disposition"] != "initialization_response"
            or "method" in reply or "error" in reply
            or not isinstance(reply.get("result"), dict)
            or reply["result"].get("sessionId", local["native_session_id"] if method != "session/new" else None)
            != local["native_session_id"]):
        raise ValueError("unverified session initialization response")
    ref, sent = journal.frame(journal.events[response["request_seq"]])
    params = sent.get("params", {})
    if (sent.get("method") != method or not isinstance(params, dict)
            or params.get("cwd") != local["workspace"]
            or method != "session/new" and params.get("sessionId") != local["native_session_id"]):
        raise ValueError("unverified session initialization request")
    return ref


def _local_proof(journal, local):
    proof = local["proof"]
    rpc = load_json(local["prompt_rpc_json"])
    basis = proof["session_start_basis"]
    if (type(proof["owner_epoch"]) is not int or proof["owner_epoch"] != local["owner_epoch"] or not identity(rpc)
            or type(proof["outbound_seq"]) is not int or type(basis["seq"]) is not int):
        raise ValueError("saved prompt owner or typed RPC identity differs")
    started = _session_proof(journal, local, basis)
    event = journal.events[proof["outbound_seq"]]
    ref, sent = journal.frame(event)
    params = sent.get("params", {})
    if (any(event[key] != local[key] for key in ("connection_id", "operation_id", "turn_id"))
            or event["direction"] != "out" or event["origin"] != "acp"
            or event["rpc_id_json"] != canonical(rpc)
            or sent.get("method") != "session/prompt" or not isinstance(params, dict)
            or params.get("sessionId") != local["native_session_id"]
            or token_text(params.get("prompt")) != local["prompt_text"]
            or proof["outbound_seq"] <= basis["seq"]):
        raise ValueError("original prompt journal record does not match the saved local round")
    return {**proof, "session_start_outbound": started, "outbound": ref, "prompt_rpc_id": rpc,
            "connection_id": local["connection_id"], "session_prompt_seq": local["session_prompt_seq"],
            "prompt_sha256": local["prompt_sha256"], "terminal_seq": local["terminal_seq"]}


def _slot_prefix(slots, due, cutoff, previous):
    for sequence, local in enumerate(slots, cutoff):
        proof = load_json(local["native_binding_json"])
        if (local["session_prompt_seq"] != sequence or "previous_turn_id" not in proof or proof["previous_turn_id"] != previous
                or any(local[key] != due[key] for key in ("task_id", "home_ref", "native_session_id", "workspace", "provider"))
                or sha(local["prompt_text"].encode()) != local["prompt_sha256"]):
            break
        yield dict(local, proof=proof)
        previous = local["turn_id"]


def _matches(turns, slots, stored):
    """Return the uniquely determined prefix of the ordered native/local alignment."""
    by_slot = {local: key for key, local in stored.items()}
    steps, starting = [], {0}
    for turn in turns:
        native_key = turn.turn, turn.prompt
        required = stored.get(native_key)
        reachable = {}
        for offset in sorted(starting):
            for index in range(offset, len(slots)):
                slot = slots[index]
                local = slot["turn_id"]
                if (slot["send_state"] != "not_sent" and slot["prompt_text"] == turn.text
                        and required in {None, local} and by_slot.get(local, native_key) == native_key):
                    reachable.setdefault(index + 1, set()).add(offset)
                # A confirmed or bound slot is the last candidate reachable from this offset.
                if slot["send_state"] == "confirmed" or local in by_slot:
                    break
        if not reachable:
            break
        steps.append(reachable)
        starting = reachable.keys()
    choices = []
    allowable = starting
    for step in reversed(steps):
        choices.append(allowable & step.keys())
        allowable = set().union(*(step[end] for end in choices[-1]))
    repeated = {slot["prompt_text"] for slot in slots[max(starting):] if slot["send_state"] == "confirmed"}
    for turn, choice in zip(turns, reversed(choices)):
        if len(choice) != 1 or turn.text in repeated and (turn.turn, turn.prompt) not in stored:
            break
        yield slots[next(iter(choice)) - 1]


def _pending(row, reason):
    return {**row.location(), "sha256": sha(row.raw), "reason": reason}


def _native_ids(binding):
    return load_json(binding["native_turn_json"]), load_json(binding["native_prompt_json"] or "null")


def _checked_checkpoint(state, claim, checkpoint, due, raw):
    if not checkpoint or any(row["session_prompt_seq"] <= checkpoint["local_seq"] for row in due):
        return None
    with state.read() as db:
        bound = db.execute("SELECT * FROM usage_turn_binding WHERE source_id=? AND native_turn_json=?",
                           (claim.source_id, canonical(checkpoint["native_turn"]))).fetchone()
    if not bound or bound["turn_id"] != checkpoint["local_turn"] or _native_ids(bound)[1] != checkpoint["native_prompt"]:
        return None
    evidence = load_json(bound["evidence_json"])
    if evidence.get("session_prompt_seq") == checkpoint["local_seq"] and any(
        ref["line"] + 1 == checkpoint["number"] and ref["byte_offset"] + ref["byte_length"] == checkpoint["offset"]
        and sha(raw[ref["byte_offset"]:checkpoint["offset"]]) == ref["sha256"] for ref in evidence["native"]
    ):
        return checkpoint
    return None


def _parse_suffix(state, claim, cutoff, kind, rows, **options):
    """Check only earlier identities that can collide with a decoded suffix start."""
    keys = defaultdict(set)
    start_type = "turn.prompt" if kind == "kimi-wire" else "turn/start"
    for row in rows:
        if row.value.get("type") == start_type and (ids := start_ids(kind, row.value)) is not None:
            turn, prompt = ids
            keys["native_turn_json"].add(canonical(turn))
            if prompt is not None:
                keys["native_prompt_json"].add(canonical(prompt))
    prior = set()
    if keys:
        with state.read() as db:
            for column, values in keys.items():
                matches = db.execute(f"""SELECT b.native_turn_json,b.native_prompt_json FROM usage_turn_binding b
                    CROSS JOIN turn t ON t.turn_id=b.turn_id WHERE b.source_id=? AND t.session_prompt_seq<?
                    AND b.{column} IN (SELECT value FROM json_each(?))""",
                    (claim.source_id, cutoff, canonical(sorted(values))))
                prior.update(_native_ids(row) for row in matches)
    return parse_native(kind, rows, prior_turns=prior, **options)


def _source_work(state, due, claim, *, evidence_store=None):
    if claim.kind == "agy-acp":
        return _agy_source_work(state, due, claim, evidence_store=evidence_store)
    first = due[0]
    verified = load_json(claim.frontier or "{}")
    (raw, source, transport, anchored), native_basis = _snapshot(first, state.store, verified)
    references = {"source": source, "identity_basis": dict(native_basis)}
    native_basis.pop("state_json_sha256", None)
    header = _source_header(first, raw)
    if header is not None and type(version := header.value.get("version")) in (int, str):
        references["native_format_version"] = version
    old_end = verified.get("bytes", 0)
    changed = old_end and not anchored and len(raw) >= old_end and prefix_digest(raw, old_end) != verified["sha256"]
    damaged = len(raw) < old_end or changed
    checkpoint = None if damaged else _checked_checkpoint(state, claim, verified.get("checkpoint"), due, raw)
    cutoff = checkpoint["local_seq"] + 1 if checkpoint else 1
    options = {k: checkpoint[k] for k in ("offset", "number", "active_model")} if checkpoint else {}
    if checkpoint and header is not None:
        options["session"] = header.value["id"]
    parser = parse_native if checkpoint is None else lambda kind, rows, **kw: _parse_suffix(
        state, claim, cutoff, kind, rows, **kw)
    native, through, problems = scan_native(claim.kind, raw, parser=parser, **options)
    if checkpoint and claim.kind == "dsh-v4" and dsh_reads_earlier_turn(native):
        checkpoint, cutoff = None, 1
        native, through, problems = scan_native(claim.kind, raw)
    if claim.kind == "kimi-wire" and any(row.value.get("type") == "environment.set_binding"
            and "cwd" in row.value and row.value["cwd"] != first["workspace"] for row in native.rows):
        raise ValueError("Kimi wire workspace differs from the saved attachment")
    batch = Batch(claim.kind, claim.scope, source, raw, [], through, problems, transport=transport)
    if damaged or through < old_end:
        scans = [_scan(row, "unknown_collection_error", (PREFIX_MISMATCH,), **references) for row in due]
        if not changed or claim.kind == "dsh-v4":
            return save_scans(state, scans, claim=claim)
        # Only known identities can be compared on a divergent copy.
        batch.units = [unit for turn in native.turns for unit in turn.units]
        return commit_batch(state, claim, batch, scans=scans)

    genesis = load_json(first["identity_evidence_json"])
    with state.read() as db:
        slots = db.execute(_SLOTS, (claim.session_key, cutoff)).fetchall()
        known = {_native_ids(row): row["turn_id"] for row in db.execute(_BOUND, (claim.session_key, cutoff, claim.source_id))}
    prefix = list(_slot_prefix(slots, first, cutoff, checkpoint["local_turn"] if checkpoint else None))
    matched = list(_matches(native.turns, prefix, known))
    journal = _JournalProof(state, first["task_id"], genesis, matched) if matched else None
    bindings, assigned, checkpoints = [], {}, []
    failure = "native and local prompt sequence has no unique verified match"
    original, advancing = None, True
    for turn, slot in zip(native.turns, matched):
        if native.first_invalid is not None and turn.terminal is None and (claim.kind != "dsh-v4" or not turn.units):
            break
        try:
            if original is None:
                basis = genesis.get("session_start_basis")
                initialization = _session_proof(journal, first, basis, genesis=genesis)
                original = {"session_start_basis": basis, "session_start_outbound": initialization}
            proof = _local_proof(journal, slot)
        except (OSError, KeyError, IndexError, TypeError, ValueError, JournalCorrupt) as exc:
            failure = f"local prompt journal proof unavailable: {exc}"
            break
        configuration_lines = {row.number: row for step in turn.execution_steps for _, row, _ in step.fields.values()}
        if turn.reply_model is not None:
            row = turn.reply_model[1]
            configuration_lines[row.number] = row
        boundaries = {row.number: row for row in turn.boundaries}
        if header is not None:
            boundaries[header.number] = header
        lines = tuple(row for _, row in sorted((boundaries | configuration_lines).items()))
        evidence = {**proof, **native_basis, "original_session": original}
        bindings.append(Binding(turn.turn, turn.prompt, slot["task_id"], slot["operation_id"], slot["turn_id"],
                                claim.session_key, evidence, lines))
        assigned[slot["operation_id"]] = turn
        advancing = advancing and turn.complete and all(line.end <= turn.terminal.end for unit in turn.units for line in unit.lines)
        if advancing:
            checkpoint = {"offset": turn.terminal.end, "number": turn.terminal.number + 1, "active_model": turn.active_model,
                          "native_turn": turn.turn, "native_prompt": turn.prompt, "local_turn": slot["turn_id"],
                          "local_seq": slot["session_prompt_seq"]}
            checkpoints.append(checkpoint)
    pending = [_pending(turn.start, failure) for turn in native.turns[len(bindings):]]
    if native.first_invalid is not None:
        pending.append(_pending(native.first_invalid, native.problems[0].reason))
    elif problems:
        decode_issue = problems[-1]
        end = raw.find(b"\n", through)
        fragment = raw[through:] if end < 0 else raw[through:end + 1]
        pending.append(_pending(Line(decode_issue.line, through, fragment, {}), decode_issue.reason))
    batch.units = [unit if index < len(bindings) or unit.state != "settled" else replace(unit, state="observed")
                   for index, turn in enumerate(native.turns) for unit in turn.units]
    scans = []
    for row in due:
        turn = assigned.get(row["operation_id"])
        if turn and (turn.complete or claim.kind == "dsh-v4" and turn.terminal and turn.units):
            scans.append(_scan(row, "complete", **references))
            continue
        status = "unknown_unsettled" if turn else "unknown_binding"
        reasons = [p.reason for p in turn.problems] if turn else [failure]
        if turn and not turn.units and claim.kind == "dsh-v4":
            reasons.append("DSH turn has no readable usage record")
        reasons.extend(p.reason for p in problems)
        scans.append(_scan(row, status, reasons, pending=pending, **references))
    project = _prepare_execution(state, evidence_store, first, assigned, bindings, scans, source) if evidence_store else None
    prefixes = _kimi_prefixes(batch, native, prefix, bindings, scans, checkpoints, project)
    commit_batch(state, claim, batch, bindings=bindings, scans=scans, checkpoint=checkpoint,
                 on_bound=project, prefixes=prefixes)


def _kimi_prefixes(batch, native, slots, bindings, scans, checkpoints, project):
    if (batch.kind != "kimi-wire" or batch.problems or len(checkpoints) < 2
            or not len(checkpoints) == len(native.turns) == len(bindings) == len(scans)
            or checkpoints[-1]["offset"] != batch.through or any(scan.state != "complete" for scan in scans)):
        return ()
    # A later matching prompt must not change the attribution of an earlier cut.
    texts = {slot["prompt_text"] for slot in slots}
    if len(texts) != len(slots) or any(binding.turn_id != slot["turn_id"] or slot["send_state"] != "confirmed"
                                      for slot, binding in zip(slots, bindings, strict=False)):
        return ()
    by_operation = {scan.operation_id: scan for scan in scans}
    if by_operation.keys() != {binding.operation_id for binding in bindings}:
        return ()
    if any(4 + sum(1 + len(unit.lines) for unit in turn.units) > MAX_ROWS for turn in native.turns):
        return ()
    projections = project.by_operation() if project else {}
    return tuple(Prefix(cutoff, binding, by_operation[binding.operation_id],
                        projections.get(binding.operation_id))
                 for cutoff, binding in zip(checkpoints, bindings, strict=True))


_CONFIGURATION_BASIS = """SELECT t.connection_id, o.selection_json, c.requested_json, c.thread_settings_json,
    c.effective_json<>'{}' FROM v026_operation o JOIN turn t USING (task_id,operation_id)
    LEFT JOIN v026_turn_configuration c USING (provider,task_id,operation_id,turn_id)
    WHERE (o.provider,o.task_id,o.operation_id,t.turn_id)=(?,?,?,?)"""
_ANSWER_BASIS = """SELECT terminal_kind, terminal_seq, answer_characters, answer_sha256,
    json_extract(outcome_json,'$.stop_reason'), json_extract(outcome_json,'$.final'),
    json_extract(outcome_json,'$.answer_attribution'), json_type(outcome_json,'$.readable_reply')
    FROM turn WHERE turn_id=? AND operation_id=?"""


@dataclass(frozen=True)
class _ExecutionProjection:
    guards: tuple
    writes: tuple

    @property
    def rows(self):
        return len(self.writes)

    @property
    def size(self):
        size = sum(encoded_size(*args) for _, _, args, _ in self.guards)
        for _, (reference, value, evidence) in self.writes:
            size += encoded_size(reference.provider, reference.task_id, reference.operation_id, value)
            if isinstance(evidence, tuple):
                size += encoded_size(reference.task_id, reference.operation_id, value, *evidence)
            else:
                size += encoded_size(canonical(evidence), evidence.get("observed_at"), evidence.get("reason"))
        return size

    def by_operation(self):
        guards, writes = defaultdict(list), defaultdict(list)
        for guard in self.guards:
            guards[guard[0]].append(guard)
        for write in self.writes:
            writes[write[1][0].operation_id].append(write)
        return {operation: _ExecutionProjection(tuple(checks), tuple(writes[operation]))
                for operation, checks in guards.items()}

    def __call__(self, db):
        for _, query, args, expected in self.guards:
            row = db.execute(query, args).fetchone()
            if (tuple(row) if row is not None else None) != expected:
                return False
        for write, args in self.writes:
            write(db, *args)
        return True


def _prepare_execution(state, evidence_store, local, assigned, bindings, scans, source):
    with state.read() as db:
        guards, writes = _execution_writes(db, state.state_root_id, evidence_store, local, assigned, bindings, scans, source)
    return _ExecutionProjection(tuple(guards), tuple(writes))


def _execution_writes(db, state_root_id, evidence_store, local, assigned, bindings, scans, source):
    from chancery.tasks.acp_configuration import execution_configuration
    from chancery.tasks.records import answer_facts

    guards, writes = [], []
    scan_by_operation = {scan.operation_id: scan for scan in scans}
    for witness in bindings:
        reference = OperationRef(local["provider"], witness.task_id, witness.operation_id)
        key = reference.provider, reference.task_id, reference.operation_id, witness.turn_id
        current = db.execute(_CONFIGURATION_BASIS, key).fetchone()
        guards.append((reference.operation_id, _CONFIGURATION_BASIS, key,
                       tuple(current) if current is not None else None))
        if current is None:
            # A legacy operation can have a valid usage binding without a shared operation row.
            continue
        native = assigned[witness.operation_id]
        binding = {
            "state_root_id": state_root_id, "provider": local["provider"], "task_id": witness.task_id,
            "operation_id": witness.operation_id, "turn_id": witness.turn_id,
            "native_session_id": local["native_session_id"], "native_turn_id": native.turn,
            "connection_id": witness.evidence["connection_id"], "prompt_rpc_id": witness.evidence["prompt_rpc_id"],
            "owner_epoch": witness.evidence["owner_epoch"],
        }
        if native.execution_steps or native.reply_model is not None:
            configuration = evidence_store.configuration(db, reference, witness.turn_id)
            effective = execution_configuration(native, binding)
            configuration = {**configuration, "effective": effective}
            write = evidence_store.record_configuration
            if hasattr(evidence_store, "prepare_configuration"):
                configuration = evidence_store.prepare_configuration(db, reference, witness.turn_id, configuration)
                write = evidence_store.write_configuration
            writes.append((write, (reference, witness.turn_id, configuration)))
        if reference.provider == "dsh" and native.terminal is not None:
            terminal = as_dict(native.terminal.value.get("data"))
            status = as_dict(terminal.get("reason")).get("kind")
            original = db.execute("SELECT * FROM turn WHERE turn_id=? AND operation_id=?",
                                  (witness.turn_id, reference.operation_id)).fetchone()
            outcome = load_json(original["outcome_json"])
            answer_key = witness.turn_id, reference.operation_id
            answer_basis = tuple(db.execute(_ANSWER_BASIS, answer_key).fetchone())
            guards.append((reference.operation_id, _ANSWER_BASIS, answer_key, answer_basis))
            if original["terminal_kind"] == "native_stop" and outcome.get("stop_reason") != "cancelled":
                if status == "completed" and answer_facts(db, reference.provider, original, outcome)["final"]:
                    business, reason = "succeeded", "bound_native_completion_with_verified_answer"
                elif status == "error":
                    business, reason = "failed", "bound_native_turn_error"
                else:
                    business, reason = None, None
                if business is not None:
                    writes.append((evidence_store.record_outcome, (reference, business, {
                        "binding": binding, "observed_at": at_time(now()),
                        "source_ref": native.terminal.reference(source), "reason": reason,
                    })))
        scan = scan_by_operation.get(witness.operation_id)
        if scan is not None:
            settled = "settled" if scan.state == "complete" else "partial" if native.units else "pending"
            anchor = native.terminal or native.start
            writes.append((evidence_store.record_settlement, (reference, settled, {
                "binding": binding, "observed_at": at_time(now()), "source_ref": anchor.reference(source),
                "reason": "bound_native_usage" if settled == "settled" else "native_usage_incomplete",
            })))
    return guards, writes


def _agy_source_work(state, due, claim, *, evidence_store=None):
    first = due[0]
    genesis = load_json(first["identity_evidence_json"])
    with state.read() as db:
        slots = db.execute(_SLOTS, (claim.session_key, 1)).fetchall()
    prefix = list(_slot_prefix(slots, first, 1, None))
    journal = _JournalProof(state, first["task_id"], genesis, prefix, include_terminals=True)
    source = "acp/prompt-results.ndjson"
    raw = bytearray()
    units, bindings, outcomes = [], [], {}
    due_ids = {row["operation_id"] for row in due}
    partial_terminals = []
    for local in prefix:
        if local["terminal_seq"] is None:
            if local["send_state"] == "not_sent":
                continue
            break
        try:
            proof = _local_proof(journal, local)
            event = journal.events[local["terminal_seq"]]
            ref, reply, frame = journal.frame_and_bytes(event)
            result = as_dict(reply.get("result"))
            if (any(event[field] != local[field] for field in ("task_id", "operation_id", "turn_id", "connection_id"))
                    or event["direction"] != "in" or event["origin"] != "acp"
                    or event["disposition"] != local["terminal_kind"] or "method" in reply
                    or canonical(reply.get("id")) != local["prompt_rpc_json"]
                    or "sessionId" in reply and reply["sessionId"] != local["native_session_id"]
                    or "sessionId" in result and result["sessionId"] != local["native_session_id"]):
                raise ValueError("agy usage response binding differs from its original prompt")
        except (OSError, ValueError, KeyError, TypeError, JournalCorrupt):
            break
        seq, rpc_id = local["session_prompt_seq"], proof["prompt_rpc_id"]
        line = Line(seq, len(raw), frame, reply)
        raw.extend(frame)
        counts = agy_prompt_usage(result) if "error" not in reply else None
        outcomes[local["operation_id"]] = counts
        bindings.append(Binding(seq, rpc_id, local["task_id"], local["operation_id"], local["turn_id"],
                                claim.session_key, {**proof, "terminal": ref}, (line,)))
        if counts is not None:
            complete = counts["total_tokens"] is not None
            units.append(Unit((seq,), None, local["terminal_at"], "acp_prompt_response_observed",
                              result["usage"], counts, "settled" if complete else "partial", (line,),
                              () if complete else (_AGY_TOTAL_MISSING,), turn=seq, prompt=rpc_id))
            if not complete and local["operation_id"] in due_ids:
                partial_terminals.append((OperationRef("agy", local["task_id"], local["operation_id"]), ref))
    scans = []
    for row in due:
        operation = row["operation_id"]
        counts = outcomes.get(operation)
        if operation not in outcomes:
            scans.append(_scan(row, "unknown_binding", ("agy prompt terminal is not bound",), source=source))
        elif counts is not None:
            # We finished reading the original immutable reply. The ledger
            # unit, independently, can settle only its observed components.
            reasons = (_AGY_TOTAL_MISSING,) if counts["total_tokens"] is None else ()
            scans.append(_scan(row, "complete", reasons, source=source, prompt_usage_components_checked=True))
        else:
            scan = _scan(row, "unknown_unsettled", (_AGY_TOTAL_MISSING,), source=source,
                         prompt_usage_components_checked=True)
            scans.append(scan._replace(next_due=None))

    def repair_prior_settlements(db):
        for operation, ref in partial_terminals:
            prior = db.execute("""
                SELECT evidence_json FROM v026_settlement
                WHERE provider='agy' AND task_id=? AND operation_id=?
                  AND state='unknown' AND reason='native_usage_unavailable'
            """, (operation.task_id, operation.operation_id)).fetchone()
            if prior is not None:
                evidence = load_json(prior["evidence_json"])
                if evidence.get("source_ref") == f"{ref['file_rel']}:{ref['seq']}":
                    evidence_store.record_settlement(db, operation, "partial",
                                                     {**evidence, "reason": "native_usage_total_unavailable"})

    batch = Batch(claim.kind, claim.scope, source, bytes(raw), units, len(raw))
    project = repair_prior_settlements if evidence_store is not None and partial_terminals else None
    return commit_batch(state, claim, batch, bindings=bindings, scans=scans, on_bound=project)


class Collector:
    """One background reader, woken after publication or by persistent retries."""

    def __init__(self, state, wake, stopped, *, evidence_store=None):
        from chancery.state.modeb_store import ModeBState

        self.state, self.wake, self.stopped = state, wake, stopped
        self.evidence_store = evidence_store if evidence_store is not None else getattr(state, "evidence_store", None)
        self._modeb = isinstance(state, ModeBState)
        if not self._modeb:
            ensure_usage_queue(state)
            with state.read() as db:
                self._startup_end = db.execute("SELECT coalesce(max(rowid),0) FROM usage_due").fetchone()[0]
            self._startup_cursor = 0
        self._closing = Event()
        self._thread = Thread(target=self._run, name="chancery-usage", daemon=True)

    def __enter__(self):
        self._unsubscribe = self.state.changes.subscribe(self.wake.set)
        self._thread.start()
        return self

    def __exit__(self, *_):
        self._unsubscribe()
        self._closing.set()
        self.wake.set()
        self._thread.join()

    def _active(self):
        return not (self.stopped.is_set() or self._closing.is_set())

    def _run(self):
        while self._active():
            self.wake.clear()
            delay = _SCAN_RETRY
            try:
                delay = self.scan_once()
            except Exception:
                _LOG.exception("Usage queue scan failed")
            if self._active():
                self.wake.wait(delay)

    def _candidates(self):
        current = now()
        restore = []
        with self.state.read() as db:
            ids = {row[0] for row in db.execute(_PENDING, (_BATCH,))}
            ids.update(row[0] for row in db.execute(_RETRY, (at_time(current), _BATCH)))
            ids.update(row[0] for row in db.execute(_AGY_RETRY, (_BATCH,)))
            if self._startup_cursor < self._startup_end:
                # Older generations have no change markers. Visit each bounded
                # slice of their original notifications once, using only keys.
                legacy = db.execute("""
                    SELECT q.rowid,q.operation_id,
                           p.operation_id IS NULL AND q.revision>coalesce(s.scanned_revision,0) AS dirty
                    FROM usage_due q LEFT JOIN usage_scan s USING(operation_id)
                    LEFT JOIN usage_pending p USING(operation_id)
                    WHERE q.rowid>? AND q.rowid<=? ORDER BY q.rowid LIMIT ?
                """, (self._startup_cursor, self._startup_end, _STARTUP_BATCH)).fetchall()
                # Drain at most one batch of unmarked candidates per pass.
                new = 0
                cursor = self._startup_cursor
                for row in legacy:
                    cursor = row["rowid"]
                    if row["dirty"] and row["operation_id"] not in ids:
                        ids.add(row["operation_id"])
                        restore.append(row["operation_id"])
                        new += 1
                        if new == _BATCH:
                            break
                else:
                    if len(legacy) < _STARTUP_BATCH:
                        cursor = self._startup_end
            else:
                cursor = self._startup_cursor
            due = db.execute(_DUE_INPUT, (canonical(sorted(ids)),)).fetchall() if ids else []
            if not due:
                retry = db.execute(_NEXT_RETRY).fetchone()
        if restore:
            # A source claim may be busy or the work may fail. Keep these
            # recovered notifications eligible after the startup cursor moves.
            with self.state.write() as db:
                db.execute("""
                    INSERT INTO usage_pending
                    SELECT q.operation_id,q.revision,q.notified_at
                    FROM usage_due q LEFT JOIN usage_scan s USING(operation_id)
                    WHERE q.operation_id IN (SELECT value FROM json_each(?))
                      AND q.revision>coalesce(s.scanned_revision,0)
                    ON CONFLICT(operation_id) DO NOTHING
                """, (canonical(restore),))
        self._startup_cursor = cursor
        if due:
            return due, _SCAN_RETRY
        if cursor < self._startup_end:
            return [], 0
        return [], max(0, (datetime.fromisoformat(retry[0]) - current).total_seconds()) if retry else _CROSS_PROCESS_POLL

    def scan_once(self):
        if self._modeb:
            from .modeb import scan_due

            return scan_due(self.state) if self._active() else None
        due, delay = self._candidates()
        groups = defaultdict(list)
        for row in due:
            if not self._active():
                return delay
            if row["reason"] == "not_sent" and row["send_state"] == "not_sent":
                save_scans(self.state, [_scan(row, "not_sent", ("original prompt was not sent",))])
            elif (not all(row[key] for key in ("session_key", "native_session_id", "home_ref"))
                  or row["provider"] != "agy" and not row["log_root_ref"]):
                save_scans(self.state, [_scan(row, "unknown_collection_error", ("saved native session or attachment is unavailable",))])
            else:
                kind = _KINDS[row["provider"]]
                scope = (row["native_session_id"], "main") if kind == "kimi-wire" else (row["native_session_id"],)
                groups[kind, scope].append(row)
        for (kind, scope), rows in groups.items():
            if not self._active():
                return delay
            try:
                if any(row["session_key"] != rows[0]["session_key"] for row in rows):
                    raise ValueError("native source identity matches multiple saved local sessions")
                claim = claim_source(self.state, kind, scope, rows[0]["session_key"])
            except ValueError as exc:
                save_scans(self.state, [_scan(row, "unknown_binding", (str(exc),)) for row in rows])
                continue
            if claim is None:
                continue
            with claimed(self.state, claim):
                try:
                    _source_work(self.state, rows, claim, evidence_store=self.evidence_store)
                except (OSError, ValueError, TypeError) as exc:
                    reason = f"original native source unavailable: {exc}"
                    status = "unknown_missing_zstd" if isinstance(exc, MissingZstd) else "unknown_collection_error"
                    save_scans(self.state, [_scan(row, status, (reason,)) for row in rows], claim=claim)
                except Exception:
                    _LOG.exception("Usage source scan failed")
        return delay
