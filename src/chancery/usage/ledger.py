"""Fenced source claims, original fragments, and atomic ledger commits."""

from collections import Counter, namedtuple
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
import json
import re
import time
from uuid import uuid4

from chancery.state import _check_private, _sync_dir
from chancery.state.write_batches import MAX_BYTES, MAX_ROWS, WriteBudget, encoded_size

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
Prefix = namedtuple("Prefix", "checkpoint binding scan projection")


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


def _seal(store, body, sealed):
    digest = sha(body)
    relative = evidence_path(digest)
    if digest in sealed:
        return digest, relative
    target = store / relative
    if not target.exists():
        with suppress(FileExistsError), write_new(target) as stream:
            stream.write(body)
    read_evidence(store, relative, len(body), digest)
    sealed.add(digest)
    return digest, relative


def _evidence(store, batch, bindings, cutoff, sealed):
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
            saved[line.offset] = (*_seal(store, line.raw, sealed), {"source": batch.source, **line.location()}, digests[end])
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


def unreferenced_usage_evidence(db, store, *, remove=False):
    """Inventory sealed orphan files. The caller holds the exclusive maintenance lock."""
    refs = evidence_references(db)
    directory = store / "usage/evidence"
    if directory.resolve() != directory:
        raise ValueError("usage evidence directory must be inside the state generation")
    _check_private(directory.lstat(), directory, directory=True)
    files = []
    for path in directory.iterdir():
        relative = path.relative_to(store).as_posix()
        if relative in refs or not re.fullmatch(r"[0-9a-f]{64}\.bin", path.name):
            continue
        info = path.lstat()
        _check_private(info, path)
        files.append((path, info.st_size))
    if remove and files:
        for path, _ in files:
            path.unlink()
        _sync_dir(directory)
    return {"count": len(files), "bytes": sum(size for _, size in files)}


def _unit_from_record(row):
    return Unit(tuple(json.loads(row["native_unit_key"])), row["model"], row["native_at"], row["time_basis"],
                json.loads(row["raw_counts_json"]), json.loads(row["token_parts_json"]), row["state"], (),
                tuple(json.loads(row["reason_json"])), json.loads(row["billing_dimensions_json"]),
                json.loads(row["native_turn_json"] or "null"), json.loads(row["native_prompt_json"] or "null"))


def _prepare_binding(db, claim, binding, refs, previous):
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
    found = previous.get(turn)
    if found is None:
        found = db.execute("SELECT task_id,operation_id,turn_id,native_prompt_json,evidence_json FROM usage_turn_binding "
                           "WHERE source_id=? AND native_turn_json=?", (claim.source_id, turn)).fetchone()
    if found is None:
        packed = canonical(basis | {"native": list(native.values())})
        previous[turn] = (*identity, prompt, packed)
        return ("INSERT INTO usage_turn_binding VALUES (?,?,?,?,?,?,?,?,?)",
                (claim.source_id, PROVIDERS[claim.kind], binding.session_key, turn, prompt, *identity, packed))
    if tuple(found)[:4] != (*identity, prompt):
        raise ValueError("native turn is already attributed to another local round")
    saved_basis = json.loads(found[4])
    saved = saved_basis.pop("native")
    joined, clashes = merge_mapping(saved_basis, basis)
    if clashes:
        raise ValueError("local turn proof differs from the existing usage binding")
    joined["native"] = list(({canonical(item): item for item in saved} | native).values())
    packed = canonical(joined)
    if packed != found[4]:
        previous[turn] = (*identity, prompt, packed)
        return ("UPDATE usage_turn_binding SET evidence_json=? WHERE source_id=? AND native_turn_json=?",
                (packed, claim.source_id, turn))


def _prepare_unit(claim, unit, binding, refs, row, *, accept_new):
    if row is None and not accept_new:
        return None, (), None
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
            return tuple(row[field] for field in RECORD), (), "duplicate"
    native = tuple(canonical(value) if value is not None else None for value in (merged.turn, merged.prompt))
    facts = (*identity, *native, merged.model, merged.at, merged.time_basis, canonical(merged.dimensions),
             canonical(merged.raw_counts), canonical(merged.parts), merged.state, canonical(merged.reasons))
    status = "inserted" if row is None else "duplicate" if tuple(row[field] for field in RECORD) == facts else "enriched"
    evidence = tuple((digest, path, canonical(locator), locator["byte_offset"] + locator["byte_length"], prefix)
                     for digest, path, locator, prefix in (refs[line.offset] for line in unit.lines))
    return facts, evidence, "conflict" if merged.state == "conflict" else status


@dataclass
class _UnitWrite:
    key: str
    binding: Binding | None
    usage_id: int | None
    old_facts: tuple | None
    facts: tuple | None = None
    status: str | None = None
    evidence: list = field(default_factory=list)


def _prepare_units(db, claim, units, assigned, refs, *, accept_new):
    planned = {}
    for unit in units:
        binding = assigned.get((unit.turn, unit.prompt))
        plan = planned.get(unit.key)
        if plan is None:
            key = canonical(unit.key)
            row = db.execute("SELECT * FROM usage_record WHERE source_id=? AND native_unit_key=?",
                             (claim.source_id, key)).fetchone()
            old_facts = tuple(row[field] for field in RECORD) if row else None
            plan = _UnitWrite(key, binding, row["usage_id"] if row else None, old_facts)
        else:
            row = dict(zip(RECORD, plan.facts), native_unit_key=plan.key)
        facts, evidence, status = _prepare_unit(claim, unit, binding, refs, row, accept_new=accept_new)
        if status is None:
            continue
        plan.facts = facts
        plan.evidence.extend(evidence)
        if plan.status in {None, "duplicate"} or status == "conflict":
            plan.status = status
        planned[unit.key] = plan
    return planned


def _put_unit(db, claim, plan):
    usage_id = plan.usage_id
    if usage_id is None:
        usage_id = db.execute(_INSERT, (claim.source_id, plan.key, PROVIDERS[claim.kind], *plan.facts)).lastrowid
    elif plan.old_facts != plan.facts:
        db.execute(_UPDATE, (*plan.facts, usage_id))
    db.executemany("INSERT OR IGNORE INTO usage_evidence VALUES (?,?,?,?,?,?)",
                   ((usage_id, *evidence) for evidence in plan.evidence))
    return usage_id


def _scope_values(source_id, scope):
    phase = scope.project, scope.run, scope.phase
    scope_key = sha(canonical([source_id, *phase, scope.binding]).encode())
    return scope_key, source_id, *phase, canonical(scope.binding), scope.state, canonical(scope.reasons)


def _put_scope(db, values, roles, members):
    db.execute("INSERT INTO usage_scope VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(scope_key) DO UPDATE SET "
               "state=excluded.state,reason_json=excluded.reason_json", values)
    db.executemany("INSERT INTO usage_scope_record VALUES (?,?,?) ON CONFLICT(scope_key,usage_id) DO UPDATE SET "
                   "role=CASE WHEN excluded.role='selected' THEN 'selected' ELSE usage_scope_record.role END",
                   ((values[0], members[key], role) for key, role in roles.items() if key in members))


_SCAN_UPSERT = ("INSERT INTO usage_scan VALUES(?,?,?,?,?) ON CONFLICT(operation_id) DO UPDATE SET "
                "scanned_revision=excluded.scanned_revision,next_due_at=excluded.next_due_at,"
                "state=excluded.state,detail_json=excluded.detail_json")


def _scan_values(scan):
    return scan.operation_id, scan.revision, scan.next_due, scan.state, canonical(scan.detail)


def _current(db, claim, scans):
    if len(scans) == 1:
        scan, = scans
        revision = db.execute("SELECT revision FROM usage_due WHERE operation_id=?", (scan.operation_id,)).fetchone()
        if revision is None or revision[0] != scan.revision:
            return None
    elif scans:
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


class _StaleSlice(Exception):
    pass


def save_scans(state, scans, *, claim=None):
    # A scan is one operation's observation. Repeated keys in the same input
    # previously ended at the last upsert even if earlier revisions differed.
    scans = tuple({scan.operation_id: scan for scan in scans}.values())
    with state.read() as db:
        if not _current(db, claim, scans):
            return
    prepared = [(_scan_values(scan), scan) for scan in scans]
    prepared = [(values, scan, encoded_size(*values, scan.operation_id)) for values, scan in prepared]
    claim_size = (encoded_size(claim.kind, PROVIDERS[claim.kind], canonical(claim.scope),
                               claim.token, at_time(now()), claim.frontier) if claim else 0)
    position = 0
    try:
        while position < len(prepared):
            with state.write() as db:
                budget = WriteBudget()
                if not _current(db, claim, ()):
                    return
                start = position
                while position < len(prepared):
                    values, scan, size = prepared[position]
                    fits = budget.add(1, size + (claim_size if position == start else 0))
                    if not fits and position != start:
                        break
                    if not _current(db, None, (scan,)):
                        raise _StaleSlice
                    db.execute(_SCAN_UPSERT, values)
                    position += 1
                    if not fits:
                        # A single existing detail_json value is indivisible.
                        break
    except _StaleSlice:
        return
    if claim:
        with state.write() as db:
            _release(db, claim)
        claim.committed = True


def _extends(batch, current, digests):
    cutoff = current.get("bytes", 0)
    return cutoff <= batch.through and (not cutoff or digests[cutoff] == current["sha256"])


def _prefix(state, batch, current, digests, sealed):
    cutoff = current.get("bytes", 0)
    digest = digests[batch.through]
    if _extends(batch, current, digests):
        result = current | {"bytes": batch.through, "sha256": digest}
        if batch.kind != "claude-jsonl":
            retain = cutoff if cutoff == batch.through else cutoff // PREFIX_BLOCK * PREFIX_BLOCK
            count = (retain + PREFIX_BLOCK - 1) // PREFIX_BLOCK
            blocks = current.get("blocks", [])[:count]
            for pos in range(len(blocks) * PREFIX_BLOCK, batch.through, PREFIX_BLOCK):
                body = batch.raw[pos:min(pos + PREFIX_BLOCK, batch.through)]
                blocks.append(_seal(state.store, body, sealed)[0])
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


def _write_prepared(db, claim, row, *, accepted, binding_writes, units, scopes, scan_values, frontier,
                    finished, project):
    if accepted and project is not None and project(db) is False:
        return False
    if claim.session_key and accepted:
        if row["session_key"] not in (None, claim.session_key):
            raise ValueError("source claim changed native session")
        if row["session_key"] is None:
            db.execute("UPDATE usage_stream SET session_key=? WHERE source_id=?", (claim.session_key, claim.source_id))
    for sql, values in binding_writes:
        db.execute(sql, values)
    members = {key: _put_unit(db, claim, plan) for key, plan in units.items()}
    for values, roles in scopes:
        _put_scope(db, values, roles, members if accepted else {})
    db.executemany(_SCAN_UPSERT, scan_values)
    if finished:
        db.execute("UPDATE usage_stream SET frontier_json=?,claim_token=NULL,claim_until=NULL WHERE source_id=?",
                   (frontier, claim.source_id))
    else:
        db.execute("UPDATE usage_stream SET frontier_json=? WHERE source_id=?", (frontier, claim.source_id))
    return True


@dataclass(frozen=True)
class _PrefixWrite:
    scans: tuple
    scan_values: tuple
    bindings: tuple
    units: dict
    frontier: str
    projection: object
    rows: int
    size: int


def _prepare_prefixes(state, claim, batch, prefixes, original, refs, digests, sealed):
    units_by_turn = {}
    for unit in batch.units:
        units_by_turn.setdefault((unit.turn, unit.prompt), []).append(unit)
    plans = []
    frontier, packed = original, claim.frontier
    with state.read() as db:
        for prefix in prefixes:
            cutoff = prefix.checkpoint["offset"]
            prior = packed
            binding, scan = prefix.binding, prefix.scan
            _, frontier = _prefix(state, replace(batch, through=cutoff), frontier, digests, sealed)
            packed = canonical(frontier | {"checkpoint": prefix.checkpoint})
            key = binding.turn, binding.prompt
            units = _prepare_units(db, claim, units_by_turn[key], {key: binding}, refs, accept_new=True)
            binding_write = _prepare_binding(db, claim, binding, refs, {})
            binding_writes = (binding_write,) if binding_write else ()
            scan_values = _scan_values(scan)
            rows = len(binding_writes) + 3  # At most two stream writes and one scan.
            size = encoded_size(claim.token, claim.session_key, claim.kind, PROVIDERS[claim.kind], canonical(claim.scope),
                                at_time(now()), prior, packed, *scan_values, scan.operation_id)
            size += sum(encoded_size(*params) for _, params in binding_writes)
            if prefix.projection is not None:
                rows += prefix.projection.rows
                size += prefix.projection.size
            for unit in units.values():
                if unit.old_facts != unit.facts:
                    rows += 1
                    size += encoded_size(unit.key, PROVIDERS[claim.kind], *unit.facts)
                rows += len(unit.evidence)
                size += sum(encoded_size(*evidence) for evidence in unit.evidence)
            if rows > MAX_ROWS or size > MAX_BYTES:
                return ()
            plans.append(_PrefixWrite((scan,), (scan_values,), binding_writes, units, packed, prefix.projection, rows, size))
    return plans


def _publish_prefixes(state, claim, plans):
    outcomes = {}
    for index, plan in enumerate(plans):
        finished = index + 1 == len(plans)
        with state.write() as db:
            budget = WriteBudget()
            row = _current(db, claim, plan.scans)
            if row is None:
                return None
            if not budget.add(plan.rows, plan.size):
                raise RuntimeError("prepared usage prefix exceeds its write budget")
            if not _write_prepared(db, claim, row, accepted=True, binding_writes=plan.bindings, units=plan.units,
                                   scopes=(), scan_values=plan.scan_values, frontier=plan.frontier,
                                   finished=finished, project=plan.projection):
                return None
        claim.frontier = plan.frontier
        outcomes.update((key, unit.status) for key, unit in plan.units.items())
    claim.committed = True
    return outcomes, True


def commit_batch(state, claim, batch, *, bindings=(), scans=(), scopes=(), checkpoint=None, on_bound=None, prefixes=()):
    if claim.kind != batch.kind or claim.scope != batch.scope:
        raise ValueError("settlement source does not match its claim")
    with state.read() as db:
        if not _current(db, claim, scans):
            return None
    original = json.loads(claim.frontier or "{}")
    sealed = set()
    refs, digests = _evidence(state.store, batch, bindings, original.get("bytes", 0), sealed)
    if (not scopes and prefixes and prefixes[0].checkpoint["offset"] > original.get("bytes", 0)
            and _extends(batch, original, digests)):
        plans = _prepare_prefixes(state, claim, batch, prefixes, original, refs, digests, sealed)
        if plans:
            _sync_dir(state.store / "usage/evidence")
            return _publish_prefixes(state, claim, plans)
    accepted, frontier = _prefix(state, batch, original, digests, sealed)
    if refs or accepted and frontier.get("blocks"):
        _sync_dir(state.store / "usage/evidence")
    if accepted and checkpoint is not None and frontier["bytes"] == batch.through:
        frontier.update(checkpoint=checkpoint)
    packed_frontier = canonical(frontier) if frontier else None
    assigned = {(binding.turn, binding.prompt): binding for binding in bindings} if accepted else {}
    # Keep the sealed DSH representation when a later copy diverges.
    readable = () if not accepted and claim.kind == "dsh-v4" else batch.units
    binding_writes, earlier_bindings = [], {}
    with state.read() as db:
        if not _current(db, claim, scans):
            return None
        if accepted:
            for binding in bindings:
                if plan := _prepare_binding(db, claim, binding, refs, earlier_bindings):
                    binding_writes.append(plan)
        units = _prepare_units(db, claim, readable, assigned, refs, accept_new=accepted)
    if not accepted:
        scopes = [replace(scope, state="unknown_collection_error", reasons=(*scope.reasons, PREFIX_MISMATCH))
                  for scope in scopes]
        scans = [scan._replace(state="unknown_collection_error", detail={**scan.detail,
                               "unknown_limits": [PREFIX_MISMATCH]}) for scan in scans]
    scopes = [(_scope_values(claim.source_id, scope), scope.roles) for scope in scopes]
    scan_values = list(map(_scan_values, scans))
    with state.write() as db:
        row = _current(db, claim, scans)
        if row is None:
            return None
        if not _write_prepared(db, claim, row, accepted=accepted, binding_writes=binding_writes, units=units,
                               scopes=scopes, scan_values=scan_values, frontier=packed_frontier,
                               finished=True, project=on_bound):
            return None
    claim.committed = True
    if not accepted and scopes:
        batch.problems.append(Problem(PREFIX_MISMATCH))
    return {key: plan.status for key, plan in units.items()}, accepted


class Importer:
    def __init__(self, state):
        self.state, self.outcomes, self.problems = state, {}, []

    def capture(self, kind, scope, load, *, caller_selection=None):
        from chancery.state.modeb_store import ModeBState

        if isinstance(self.state, ModeBState):
            from chancery.state.modeb_usage import ModeBUsage, usage_stream

            ledger = ModeBUsage(self.state)
            stream = usage_stream(PROVIDERS[kind], kind, scope)
            deadline = time.monotonic() + CLAIM_SECONDS
            while (lease := self.state.leases.try_acquire("host", f"usage:{stream}")) is None:
                if time.monotonic() >= deadline:
                    raise RuntimeError("usage source is still claimed by another reader")
                time.sleep(0.025)
            with lease:
                result, batch, scopes = self._load(kind, scope, load, caller_selection)
                if batch.kind != kind or batch.scope != scope:
                    raise ValueError("settlement source does not match its claim")
                committed = ledger.apply_batch(batch, scopes=scopes)
            self._notice(kind, scope, batch, scopes, committed)
            return result
        deadline = time.monotonic() + CLAIM_SECONDS + 1
        while (claim := claim_source(self.state, kind, scope)) is None:
            if time.monotonic() >= deadline:
                raise RuntimeError("usage source is still claimed by another reader")
            time.sleep(0.025)
        with claimed(self.state, claim):
            result, batch, scopes = self._load(kind, scope, load, caller_selection)
            selected = {unit.key for unit in batch.units}
            if any(not window.roles.keys() <= selected for window in scopes):
                raise ValueError("usage scope references a unit outside the selected original")
            committed = commit_batch(self.state, claim, batch, scopes=scopes)
            if committed is None:
                raise RuntimeError("usage source claim expired before the scan was committed")
        self._notice(kind, scope, batch, scopes, committed[0])
        return result

    @staticmethod
    def _load(kind, scope, load, caller_selection):
        if caller_selection is None:
            return load()
        batch = load()
        binding = {"provider": PROVIDERS[kind], "caller_session_id": scope[0],
                   **batch.original(), **caller_selection}
        reasons = tuple(problem.reason for problem in batch.problems)
        window = Scope(project=batch.project, run=None, phase=None, binding=binding,
                       roles={unit.key: "selected" for unit in batch.units},
                       state="unknown_unsettled" if reasons else "complete", reasons=reasons)
        return batch, batch, [window]

    def _notice(self, kind, scope, batch, scopes, committed):
        for key, status in committed.items():
            identity = kind, scope, key
            if self.outcomes.get(identity) in {None, "duplicate"} or status == "conflict":
                self.outcomes[identity] = status
        self.problems.extend(p.describe(batch.source) for p in batch.problems)
        reported = {p.reason for p in batch.problems}
        self.problems.extend(Problem(reason).describe(batch.source) for window in scopes
                             for reason in window.reasons if reason not in reported)

    def missing_callers(self, kind, selection, problems):
        for problem in problems:
            if problem not in self.problems:
                binding = {"provider": PROVIDERS[kind], "source": problem["source"], **selection}
                self.missing(Scope(project=None, run=None, phase=None, binding=binding, roles={},
                                   state=problem["state"], reasons=(problem["reason"],)), problem=problem)

    def missing(self, scope, *, problem=None):
        from chancery.state.modeb_store import ModeBState

        if isinstance(self.state, ModeBState):
            from chancery.state.modeb_usage import ModeBUsage

            ModeBUsage(self.state).put_scope("unavailable", "import", scope)
        else:
            values = _scope_values(None, scope)
            with self.state.write() as db:
                _put_scope(db, values, scope.roles, {})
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
