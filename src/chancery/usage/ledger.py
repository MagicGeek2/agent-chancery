"""Fenced source claims, original fragments, and atomic ledger commits."""

from collections import Counter, namedtuple
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
import json
import time
from uuid import uuid4

from chancery.state import _sync_dir

from .source import (PREFIX_BLOCK, PROVIDERS, Problem, RetainedPrefix, Unit, at_time, block_refs, canonical,
                     cleanup_usage_staging, evidence_path, hash_range, merge_mapping, merge_units, prefix_digest,
                     read_evidence, sha, validate_reference, write_new)


CLAIM_SECONDS = 45
ATTRIBUTION = ("task_id", "operation_id", "turn_id")
RECORD = (*ATTRIBUTION, "native_turn_json", "native_prompt_json", "model", "native_at", "time_basis",
          "billing_dimensions_json", "raw_counts_json", "token_parts_json", "state", "reason_json")
_INSERT = (f"INSERT INTO usage_record(source_id,native_unit_key,provider,{','.join(RECORD)}) "
           f"VALUES ({','.join('?' for _ in range(3 + len(RECORD)))})")
_UPDATE = f"UPDATE usage_record SET {','.join(f'{field}=?' for field in RECORD)} WHERE usage_id=?"
PREFIX_MISMATCH = "source prefix differs from the verified frontier"


def now():
    return datetime.now(UTC)


@dataclass
class Claim:
    source_id: int
    kind: str
    scope: tuple
    session_key: str | None
    token: str
    frontier: str | None
    committed: bool = False


Binding = namedtuple("Binding", "turn prompt task_id operation_id turn_id session_key evidence lines")
Scan = namedtuple("Scan", "operation_id revision state detail next_due")


@dataclass(frozen=True)
class Scope:
    project: str | None
    run: str | None
    phase: str | None
    binding: dict
    roles: dict
    state: str = "complete"
    reasons: tuple[str, ...] = ()


def claim_source(state, kind, scope, session_key=None):
    with state.write() as db:
        current = now()
        packed, provider = canonical(scope), PROVIDERS[kind]
        if session_key:
            session = db.execute(
                "SELECT provider,native_session_id FROM native_session WHERE session_key=?", (session_key,),
            ).fetchone()
            if not session or tuple(session) != (provider, scope[0]):
                raise ValueError("native source identity differs from saved session")
        db.execute("INSERT INTO usage_stream(source_kind,provider,native_scope) VALUES(?,?,?) "
                   "ON CONFLICT(source_kind,native_scope) DO NOTHING", (kind, provider, packed))
        row = db.execute("SELECT * FROM usage_stream WHERE source_kind=? AND native_scope=?", (kind, packed)).fetchone()
        if session_key and row["session_key"] not in (None, session_key):
            raise ValueError("native source is already bound to a different local session")
        if row["claim_until"] and row["claim_until"] > at_time(current):
            return None
        token = uuid4().hex
        db.execute("UPDATE usage_stream SET claim_token=?,claim_until=? WHERE source_id=?",
                   (token, at_time(current + timedelta(seconds=CLAIM_SECONDS)), row["source_id"]))
        return Claim(row["source_id"], kind, scope, session_key, token, row["frontier_json"])


@contextmanager
def claimed(state, claim):
    try:
        yield
    finally:
        if not claim.committed:
            with state.write() as db:
                _release(db, claim)


def _release(db, claim):
    db.execute("UPDATE usage_stream SET claim_token=NULL,claim_until=NULL WHERE source_id=? AND claim_token=?",
               (claim.source_id, claim.token))


def _seal(store, body):
    digest = sha(body)
    relative = evidence_path(digest)
    target = store / relative
    if not target.exists():
        with suppress(FileExistsError), write_new(target) as stream:
            stream.write(body)
    read_evidence(store, relative, len(body), digest)
    return digest, relative


def _evidence(store, batch, bindings, cutoff):
    raw = batch.raw
    lines = {line.end: line for unit in batch.units for line in unit.lines}
    lines.update((line.end, line) for binding in bindings for line in binding.lines)
    prefix, position, saved, digests = None, 0, {}, {}
    for end in sorted(lines.keys() | {min(cutoff, batch.through), batch.through}):
        line = lines.get(end)
        if end > batch.through or line and raw[line.offset:end] != line.raw:
            raise ValueError("usage evidence leaves the checked source prefix")
        prefix = hash_range(raw, end, position, prefix)
        position, digests[end] = end, prefix.hexdigest()
        if line:
            saved[line.offset] = (*_seal(store, line.raw), {"source": batch.source, **line.location()}, digests[end])
    return saved, digests


def evidence_references(db):
    """List every sealed reference in the caller's database snapshot."""
    refs = {}

    def record(path, size, digest):
        validate_reference(path, size, digest)
        if refs.setdefault(path, (size, digest)) != (size, digest):
            raise ValueError("inconsistent size for sealed usage evidence")

    for relative, digest, location in db.execute("SELECT file_rel,body_sha256,locator_json FROM usage_evidence"):
        record(relative, json.loads(location)["byte_length"], digest)
    for (basis,) in db.execute("SELECT evidence_json FROM usage_turn_binding"):
        for entry in json.loads(basis)["native"]:
            record(entry["file_rel"], entry["byte_length"], entry["sha256"])
    for (frontier,) in db.execute("SELECT frontier_json FROM usage_stream WHERE frontier_json IS NOT NULL"):
        for ref in block_refs(json.loads(frontier)):
            record(*ref)
    return refs


def _unit_from_record(row):
    return Unit(tuple(json.loads(row["native_unit_key"])), row["model"], row["native_at"], row["time_basis"],
                json.loads(row["raw_counts_json"]), json.loads(row["token_parts_json"]), row["state"], (),
                tuple(json.loads(row["reason_json"])), json.loads(row["billing_dimensions_json"]),
                json.loads(row["native_turn_json"] or "null"), json.loads(row["native_prompt_json"] or "null"))


def _bind(db, claim, provider, binding, refs):
    if binding.session_key != claim.session_key:
        raise ValueError("usage turn session differs from source claim")
    turn, prompt = canonical(binding.turn), None if binding.prompt is None else canonical(binding.prompt)
    identity = (binding.task_id, binding.operation_id, binding.turn_id)
    basis = binding.evidence
    native = {}
    for line in binding.lines:
        digest, path, locator, _ = refs[line.offset]
        fragment = locator | {"sha256": digest, "file_rel": path}
        native[canonical(fragment)] = fragment
    found = db.execute("SELECT task_id,operation_id,turn_id,native_prompt_json,evidence_json FROM usage_turn_binding "
                       "WHERE source_id=? AND native_turn_json=?", (claim.source_id, turn)).fetchone()
    if found is None:
        db.execute("INSERT INTO usage_turn_binding VALUES (?,?,?,?,?,?,?,?,?)",
                   (claim.source_id, provider, binding.session_key, turn, prompt, *identity,
                    canonical(basis | {"native": list(native.values())})))
        return
    if tuple(found)[:4] != (*identity, prompt):
        raise ValueError("native turn is already attributed to another local round")
    previous = json.loads(found["evidence_json"])
    saved = previous.pop("native")
    joined, clashes = merge_mapping(previous, basis)
    if clashes:
        raise ValueError("local turn proof differs from the existing usage binding")
    joined["native"] = list(({canonical(item): item for item in saved} | native).values())
    packed = canonical(joined)
    if packed != found["evidence_json"]:
        db.execute("UPDATE usage_turn_binding SET evidence_json=? WHERE source_id=? AND native_turn_json=?",
                   (packed, claim.source_id, turn))


def _put_unit(db, claim, unit, binding, refs, *, accept_new):
    key = canonical(unit.key)
    row = db.execute("SELECT * FROM usage_record WHERE source_id=? AND native_unit_key=?", (claim.source_id, key)).fetchone()
    if row is None and not accept_new:
        return None, None
    identity = tuple(getattr(binding, name) for name in ATTRIBUTION) if binding else (None, None, None)
    merged = unit
    if row:
        previous = tuple(row[name] for name in ATTRIBUTION)
        if binding and previous[0] is not None and identity != previous:
            raise ValueError("settlement is already attributed to another local round")
        if not binding:
            identity = previous
        merged = merge_units(_unit_from_record(row), unit, claim.kind)
        version = unit.dimensions.get("native_format_version")
        if claim.kind == "dsh-v4" and version is not None and "native_format_version" not in merged.dimensions:
            merged = replace(merged, dimensions={**merged.dimensions, "native_format_version": version})
        if not accept_new and merged.state != "conflict":
            return row["usage_id"], "duplicate"
    native = tuple(canonical(value) if value is not None else None for value in (merged.turn, merged.prompt))
    facts = (*identity, *native, merged.model, merged.at, merged.time_basis, canonical(merged.dimensions),
             canonical(merged.raw_counts), canonical(merged.parts), merged.state, canonical(merged.reasons))
    if row is None:
        cursor = db.execute(_INSERT, (claim.source_id, key, PROVIDERS[claim.kind], *facts))
        usage_id, status = cursor.lastrowid, "inserted"
    else:
        usage_id = row["usage_id"]
        status = "duplicate"
        if tuple(row[field] for field in RECORD) != facts:
            db.execute(_UPDATE, (*facts, usage_id))
            status = "enriched"
    if merged.state == "conflict":
        status = "conflict"
    db.executemany("INSERT OR IGNORE INTO usage_evidence VALUES (?,?,?,?,?,?)",
                   ((usage_id, digest, path, canonical(locator), locator["byte_offset"] + locator["byte_length"], prefix)
                    for digest, path, locator, prefix in (refs[line.offset] for line in unit.lines)))
    return usage_id, status


def _put_scope(db, source_id, scope, members):
    phase = scope.project, scope.run, scope.phase
    scope_key = sha(canonical([source_id, *phase, scope.binding]).encode())
    db.execute("INSERT INTO usage_scope VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(scope_key) DO UPDATE SET "
               "state=excluded.state,reason_json=excluded.reason_json",
               (scope_key, source_id, *phase, canonical(scope.binding), scope.state, canonical(scope.reasons)))
    db.executemany("INSERT INTO usage_scope_record VALUES (?,?,?) ON CONFLICT(scope_key,usage_id) DO UPDATE SET "
                   "role=CASE WHEN excluded.role='selected' THEN 'selected' ELSE usage_scope_record.role END",
                   ((scope_key, members[key], role) for key, role in scope.roles.items() if key in members))


def _put_scans(db, scans):
    db.executemany("INSERT INTO usage_scan VALUES(?,?,?,?,?) ON CONFLICT(operation_id) DO UPDATE SET "
                   "scanned_revision=excluded.scanned_revision,next_due_at=excluded.next_due_at,"
                   "state=excluded.state,detail_json=excluded.detail_json",
                   [(s.operation_id, s.revision, s.next_due, s.state, canonical(s.detail)) for s in scans])


def _current(db, claim, scans):
    if scans:
        wanted = {scan.operation_id: scan.revision for scan in scans}
        found = dict(db.execute(
            "SELECT operation_id,revision FROM usage_due WHERE operation_id IN (SELECT value FROM json_each(?))",
            (canonical(list(wanted)),)))
        if wanted != found:
            return None
    if claim is None:
        return True
    return db.execute("""SELECT session_key FROM usage_stream WHERE source_id=? AND source_kind=? AND provider=?
        AND native_scope=? AND claim_token=? AND claim_until>? AND frontier_json IS ?""",
        (claim.source_id, claim.kind, PROVIDERS[claim.kind], canonical(claim.scope),
         claim.token, at_time(now()), claim.frontier)).fetchone()


def save_scans(state, scans, *, claim=None):
    with state.write() as db:
        if not _current(db, claim, scans):
            return
        _put_scans(db, scans)
        if claim:
            _release(db, claim)
    if claim:
        claim.committed = True


def _prefix(state, batch, current, digests):
    cutoff = current.get("bytes", 0)
    digest = digests[batch.through]
    extends = cutoff <= batch.through and (not cutoff or digests[cutoff] == current["sha256"])
    if extends:
        result = current | {"bytes": batch.through, "sha256": digest}
        if batch.kind != "claude-jsonl":
            retain = cutoff if cutoff == batch.through else cutoff // PREFIX_BLOCK * PREFIX_BLOCK
            count = (retain + PREFIX_BLOCK - 1) // PREFIX_BLOCK
            blocks = current.get("blocks", [])[:count]
            for pos in range(len(blocks) * PREFIX_BLOCK, batch.through, PREFIX_BLOCK):
                body = batch.raw[pos:min(pos + PREFIX_BLOCK, batch.through)]
                blocks.append(_seal(state.store, body)[0])
            result["blocks"] = blocks
        if cutoff != batch.through:
            result.pop("transport", None)
        if batch.transport and batch.through == len(batch.raw):
            result["transport"] = batch.transport
        return True, result
    if batch.kind == "claude-jsonl":
        # Claude message IDs survive independently selected fragments and subagent copies.
        return True, current
    # Every non-Claude frontier published by this schema retains the prefix blocks.
    shorter = batch.through < cutoff and "blocks" in current
    return shorter and prefix_digest(RetainedPrefix(state.store, current), batch.through) == digest, current


def commit_batch(state, claim, batch, *, bindings=(), scans=(), scopes=(), checkpoint=None):
    if claim.kind != batch.kind or claim.scope != batch.scope:
        raise ValueError("settlement source does not match its claim")
    with state.read() as db:
        if not _current(db, claim, scans):
            return None
    original = json.loads(claim.frontier or "{}")
    refs, digests = _evidence(state.store, batch, bindings, original.get("bytes", 0))
    accepted, frontier = _prefix(state, batch, original, digests)
    if refs or accepted and frontier.get("blocks"):
        _sync_dir(state.store / "usage/evidence")
    results = {}
    with state.write() as db:
        row = _current(db, claim, scans)
        if row is None:
            return None
        if accepted and checkpoint is not None and frontier["bytes"] == batch.through:
            frontier.update(checkpoint=checkpoint)
        if claim.session_key and accepted:
            if row["session_key"] not in (None, claim.session_key):
                raise ValueError("source claim changed native session")
            db.execute("UPDATE usage_stream SET session_key=? WHERE source_id=?", (claim.session_key, claim.source_id))
        provider = PROVIDERS[claim.kind]
        assigned = {}
        if accepted:
            for binding in bindings:
                _bind(db, claim, provider, binding, refs)
                assigned[binding.turn, binding.prompt] = binding
        # Keep the sealed DSH representation when a later copy diverges.
        readable = () if not accepted and claim.kind == "dsh-v4" else batch.units
        for unit in readable:
            record_id, status = _put_unit(db, claim, unit, assigned.get((unit.turn, unit.prompt)), refs, accept_new=accepted)
            if record_id is not None:
                previous = results.get(unit.key, (None, None))[1]
                if previous in {None, "duplicate"} or status == "conflict":
                    results[unit.key] = record_id, status
        members = {key: row_id for key, (row_id, _) in results.items()} if accepted else {}
        if not accepted:
            if scopes:
                batch.problems.append(Problem(PREFIX_MISMATCH))
                scopes = [replace(scope, state="unknown_collection_error", reasons=(*scope.reasons, PREFIX_MISMATCH)) for scope in scopes]
            scans = [scan._replace(state="unknown_collection_error", detail={**scan.detail,
                                   "unknown_limits": [PREFIX_MISMATCH]}) for scan in scans]
        for scope in scopes:
            _put_scope(db, claim.source_id, scope, members)
        _put_scans(db, scans)
        db.execute("UPDATE usage_stream SET frontier_json=?,claim_token=NULL,claim_until=NULL WHERE source_id=?",
                   (canonical(frontier) if frontier else None, claim.source_id))
    claim.committed = True
    return {key: status for key, (_, status) in results.items()}, accepted


class Importer:
    def __init__(self, state):
        self.state, self.outcomes, self.problems = state, {}, []

    def capture(self, kind, scope, load, *, caller_selection=None):
        deadline = time.monotonic() + CLAIM_SECONDS + 1
        while (claim := claim_source(self.state, kind, scope)) is None:
            if time.monotonic() >= deadline:
                raise RuntimeError("usage source is still claimed by another reader")
            time.sleep(0.025)
        with claimed(self.state, claim):
            if caller_selection is None:
                result, batch, scopes = load()
            else:
                result = batch = load()
                binding = {"provider": PROVIDERS[kind], "caller_session_id": scope[0],
                           **batch.original(), **caller_selection}
                reasons = tuple(problem.reason for problem in batch.problems)
                status = "unknown_unsettled" if reasons else "complete"
                scopes = [Scope(project=batch.project, run=None, phase=None, binding=binding,
                                roles={unit.key: "selected" for unit in batch.units}, state=status, reasons=reasons)]
            selected = {unit.key for unit in batch.units}
            if any(not window.roles.keys() <= selected for window in scopes):
                raise ValueError("usage scope references a unit outside the selected original")
            committed = commit_batch(self.state, claim, batch, scopes=scopes)
            if committed is None:
                raise RuntimeError("usage source claim expired before the scan was committed")
        for key, status in committed[0].items():
            identity = kind, scope, key
            if self.outcomes.get(identity) in {None, "duplicate"} or status == "conflict":
                self.outcomes[identity] = status
        self.problems.extend(p.describe(batch.source) for p in batch.problems)
        reported = {p.reason for p in batch.problems}
        self.problems.extend(Problem(reason).describe(batch.source) for window in scopes
                             for reason in window.reasons if reason not in reported)
        return result

    def missing_callers(self, kind, selection, problems):
        for problem in problems:
            if problem not in self.problems:
                binding = {"provider": PROVIDERS[kind], "source": problem["source"], **selection}
                self.missing(Scope(project=None, run=None, phase=None, binding=binding, roles={},
                                   state=problem["state"], reasons=(problem["reason"],)), problem=problem)

    def missing(self, scope, *, problem=None):
        with self.state.write() as db:
            _put_scope(db, None, scope, {})
        if problem:
            self.problems.append(problem)
        else:
            status = "failed" if scope.state == "failed" else "unknown"
            self.problems.extend(Problem(reason, state=status).describe(scope.binding.get("source")) for reason in scope.reasons)

    def receipt(self):
        unique = {(p["state"], p.get("source"), p.get("line"), p["reason"]): p for p in self.problems}
        counts = dict.fromkeys(("inserted", "duplicate", "enriched", "conflict", "failed", "unknown"), 0)
        counts.update(Counter((*self.outcomes.values(), *(key[0] for key in unique))))
        return counts, list(unique.values())
