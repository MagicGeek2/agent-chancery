"""Recompute and import v1 evidence in its selected capture windows."""

from collections import defaultdict
from pathlib import Path

from .callers import OPTIONAL, PRIMARY, claude, claude_replies, codex, codex_identity
from .ledger import Scope
from .manifest_evidence import EVIDENCE_ERRORS, IDS, context, provider_name
from .native import dsh_log_name, dsh_session, scan_native
from .pricing import aggregate
from .report import _report, price_unit, token_totals, totals
from .source import (Batch, Problem, as_dict, count, decoded, first_record, load_json, relative_path, require,
                     sha, source_info, sum_complete, text, utc)


INPUT_SCHEMA = "agent-chancery-usage-input-v1"
PHASE = ("source_project", "run_id", "phase")
NATIVE = {"kimi": "kimi-wire", "dsh": "dsh-v4"}
KIMI_WIRE_NAMES = {"wire.jsonl", "wire.jsonl.zstd", "wire.jsonl.zst"}
REQUEST_COUNTS = dict.fromkeys(("native_persisted_attempt_settlements", "native_model_request_records",
                               "complete_model_streams", "reported_usage_records", "http_sends", "http_accepts"))
SCOPE_KEYS = ("provider", "source", *IDS, "native_turn", "native_session_id", "caller_session_id")


class Evidence:
    def __init__(self, root):
        self.root = Path(root).expanduser().resolve()
        require(self.root.is_dir(), "evidence root is not a directory")
        self.sources, self.originals = {}, {}

    def path(self, reference, base=None):
        return relative_path(self.root, reference, base=base or self.root)

    def ref(self, reference, base=None):
        return self.path(reference, base).relative_to(self.root).as_posix()

    def open(self, reference, base=None, *, task=None):
        name = self.ref(reference, base)
        require(task is None or Path(name).parent.name == Path(reference).parent.name == task,
                "native copy path belongs to a different task")
        if name in self.originals:
            return name, self.originals[name]
        try:
            raw = (self.root / name).read_bytes()
        except OSError as exc:
            raise ValueError(f"cannot read selected evidence: {name}") from exc
        self.originals[name] = raw
        self.sources[name] = source_info(name, raw)
        return name, raw

    def json(self, reference, base=None):
        return load_json(self.open(reference, base)[1])

    def original(self, copies, base, task, name_matches, missing):
        matches = [copy for copy in copies if name_matches(Path(copy["path"]).name)]
        require(len(matches) == 1, missing)
        copy = matches[0]
        return self._verified_copy(copy, base, task)

    def _verified_copy(self, copy, base, task, *, allow_partial=False):
        source, raw = self.open(copy["path"], base, task=task)
        require(copy.get("sha256") == self.sources[source]["sha256"] and count(copy.get("bytes")) == len(raw),
                "native copy digest or size differs from retained manifest")
        return source, decoded(raw, copy["path"], allow_partial=allow_partial)

    def dsh_original(self, copies, base, task, session, baseline):
        snapshots, failures = [], []
        for copy in copies:
            name = as_dict(copy).get("path")
            if not text(name) or Path(name).parent.name != task or not dsh_log_name(Path(name).name):
                continue
            try:
                source, raw = self._verified_copy(copy, base, task, allow_partial=True)
                require(dsh_session(as_dict(first_record(raw))) == session, "native session identity differs from report")
            except EVIDENCE_ERRORS as exc:
                failures.append(str(exc))
            else:
                snapshots.append((source, raw))
        require(snapshots, failures[0] if failures else "unknown_no_native_original: no verified task-bound native copy")
        # Read one representation of the session, preferring the known earlier bytes.
        return max(snapshots, key=lambda item: (item[1].startswith(baseline), len(item[1])))


def _prefix(raw, baseline, message):
    require(not baseline or baseline.endswith(b"\n") and raw.startswith(baseline), message)
    return sha(baseline) if baseline else None


def _scope(phase, row, roles=None, **proof):
    binding = {key: row[key] for key in SCOPE_KEYS if key in row}
    return Scope(*phase, binding={**binding, **proof}, roles=roles or {}, state=row["accounting_status"],
                 reasons=tuple(row.get("unknown_limits", ())))


def _row(meta, amounts, reasons, *, status="unknown_unsettled"):
    if amounts["total_tokens"] is not None:
        return {**meta, **amounts, "accounting_status": "complete"}
    return {**meta, **amounts, "accounting_status": status,
            "unknown_limits": list(dict.fromkeys(reasons or (status,)))}


def _split(units, boundary, counted=(), *, select=True):
    new, baseline, selected = [], {}, {}
    for unit in units:
        if unit.lines[0].end <= boundary or unit.key in counted:
            baseline[unit.key] = "baseline"
        else:
            new.append(unit)
            if select:
                selected[unit.key] = "selected"
    return new, baseline | selected


def _sum_parts(units, fields):
    return {key: sum_complete(unit.parts.get(key) if unit.state != "conflict" else None for unit in units)
            for key in fields}


def _prices(pricing, provider, units, source, *, incomplete):
    records = []
    for unit in units:
        line = unit.lines[0]
        ids = {"message_id": unit.key[0]} if provider == "claude-code" else {}
        records.append({**price_unit(pricing, provider, unit), **ids, "line": line.number, "source_ref": line.reference(source)})
    return {**aggregate(records, incomplete=incomplete, preferences=pricing.preferences), "records": records}


class _Unavailable(ValueError):
    """The selected source could not be verified, before any ledger commit."""


class Manifest:
    def __init__(self, root, reference, pricing):
        self.evidence, self.reference, self.pricing = Evidence(root), reference, pricing
        self.callers, self.native = {}, {}
        self.claude_ids = defaultdict(set)
        spec = self.evidence.json(reference)
        require(isinstance(spec, dict) and spec.get("schema") == INPUT_SCHEMA, "unsupported usage input schema")
        require(isinstance(spec.get("runs"), list) and spec["runs"], "manifest requires a nonempty runs list")
        self.phases = {}
        calls, humans, known = {}, {}, defaultdict(set)
        for item in spec["runs"]:
            require(isinstance(item, dict) and all(text(item.get(k)) for k in PHASE), "run requires source_project, run_id and phase")
            phase = tuple(item[k] for k in PHASE)
            require(phase not in self.phases and item.get("kind") in ("daily", "exam"), "duplicate phase or invalid run kind")
            require(all(isinstance(item.get(k, []), list) for k in ("caller", "native_reports")), "manifest source selections must be lists")
            base = self.evidence.path(item.get("path", "."))
            bindings = known[phase[:2]]
            fields, facts = context(self.evidence, base, item, calls, humans, bindings)
            self.phases[phase] = item, base, fields, facts, frozenset(bindings)

    def _missing(self, ingest, phase, meta, status, reason):
        row = _row(meta, {"reported_settled_tokens": None, "total_tokens": None}, (reason,), status=status)
        if "task_id" in meta:
            row = {"operation_id": None, "turn_id": None, "request_counts": REQUEST_COUNTS.copy(), **row}
        if ingest:
            ingest.missing(_scope(phase, row))
        if "task_id" in meta:
            # The requested turn is part of the search scope, not a usage binding.
            row["turn_id"] = None
        return row

    def _capture(self, ingest, phase, meta, kind, scope, parse):
        def build():
            try:
                batch, windows = parse()
            except EVIDENCE_ERRORS as exc:
                raise _Unavailable(str(exc)) from exc
            original = batch.original() if ingest and windows else {}
            scopes = [_scope(phase, row, roles, **original, **proof) for row, roles, proof in windows] if ingest else ()
            return [window[0] for window in windows], batch, scopes

        try:
            return ingest.capture(kind, scope, build) if ingest else build()[0]
        except _Unavailable as exc:
            return [self._missing(ingest, phase, meta, "unknown_collection_error", str(exc))]

    def _caller(self, ingest, phase, base, ref, facts):
        if isinstance(ref, str):
            ref = {"path": ref}
        ref = ref if isinstance(ref, dict) else {}
        provider, session = ref.get("provider", "codex"), facts["thread"]
        meta = {"provider": provider, "caller_session_id": session, "source": ref.get("path")}
        try:
            require(provider in ("codex", "claude-code"), "invalid caller source selection")
            source, raw = self.evidence.open(ref["path"], base)
            raw = decoded(raw, ref["path"])
            first = first_record(raw) if provider == "codex" else None
            if "provider" not in ref and isinstance(first, dict) and first.get("type") != "session_meta":
                provider = meta["provider"] = "claude-code"
            if provider == "codex":
                require(codex_identity(first)[0] == session, "caller snapshot belongs to another events thread")
        except EVIDENCE_ERRORS as exc:
            return [self._missing(ingest, phase, meta, "unknown_collection_error", str(exc))]

        def parse():
            is_claude = provider == "claude-code"
            if is_claude:
                batches, problems = claude(raw, source)
                require({b.scope[0] for b in batches} == {session}, "Claude snapshot has no unique matching caller session")
                batch, = batches
                batch.problems = problems
                units = [u for u, _ in claude_replies(batches).values()]
            key = provider, session
            prior = self.callers.get(key)
            explicit = ref.get("baseline")
            baseline = decoded(self.evidence.open(explicit, base)[1], explicit) if explicit else (prior[1] if prior else b"")
            require(not prior or prior == (phase[:2], baseline), "caller baseline overlaps an already counted frontier")
            prefix = _prefix(raw, baseline, "caller phase baseline is not an exact original prefix")
            counted = self.claude_ids[phase[:2], session] if is_claude else set()
            if not is_claude:
                batch = codex(raw, source, baseline_bytes=len(baseline))
                units = batch.units
            new, roles = _split(units, len(baseline), counted)
            reasons = [problem.reason for problem in batch.problems]
            complete = not reasons and all(u.state == "settled" for u in new)
            amounts = token_totals(new, complete=complete)
            extra, end = self._caller_fields(provider, batch, new, amounts)
            if facts["unsettled"]:
                reasons.append("caller event window lacks a complete turn")
                amounts["total_tokens"] = None
            # An unchanged Codex frontier establishes a zero window.
            if not is_claude and units and not new and not batch.problems:
                amounts.update(reported_settled_tokens=0, total_tokens=0 if complete and not reasons else None)
            if not complete and not reasons:
                reasons.extend(reason for unit in new for reason in unit.reasons)
            status = "unknown_unsettled" if reasons or not complete else "unknown_no_usage"
            frontier = {"source": source, "sha256": sha(raw), "prior_prefix_sha256": prefix, **end}
            row = _row({**meta, **extra, "baseline": "exact_original_prefix" if prefix else "retained_session_start",
                        "model_returns_observed": len(new), "original_frontier": frontier},
                       {key: amounts[key] for key in ("total_tokens", "reported_settled_tokens")}, reasons, status=status)
            counted.update(u.key for u in new)
            if not batch.problems:
                self.callers[key] = phase[:2], raw
            return batch, [(row, roles, {})]

        kind = "codex-rollout" if provider == "codex" else "claude-jsonl"
        return self._capture(ingest, phase, meta, kind, (session,), parse)

    def _caller_fields(self, provider, batch, units, amounts):
        positions = [u.lines[0].number for u in units]
        fields = {key for u in units for key in u.parts}
        if provider == "codex":
            reported = _sum_parts(units, (*PRIMARY, *(key for key in OPTIONAL if key in fields)))
            return ({"reported_tokens": reported if batch.units else None,
                     "pricing": _prices(self.pricing, provider, units, batch.source, incomplete=bool(batch.problems))},
                    {"new_token_count_lines": positions, "last_cumulative_line": batch.units[-1].key[0] if batch.units else None})
        pricing = _prices(self.pricing, provider, units, batch.source, incomplete=bool(batch.problems))
        unpriced = [p.describe(batch.source) for p in batch.problems]
        unpriced.extend(Problem("; ".join(p["unknown_limits"]), p["line"]).describe(batch.source) | {"message_id": p["message_id"]}
                        for p in pricing["records"] if p["cost_usd"] is None)
        return ({"token_components": _sum_parts(units, sorted(fields - {"input_tokens", "total_tokens"})),
                 "reported_tokens": {"total_tokens": amounts["total_tokens"], "output_tokens": amounts["reported_output_tokens"]},
                 "pricing": pricing, "unpriced_records": unpriced},
                {"new_reply_ids": [u.key[0] for u in units], "new_usage_lines": positions})

    def _native_session(self, ingest, phase, base, meta, session, known):
        provider = meta["provider"]
        kind = NATIVE[provider]
        task, session_id = meta["task_id"], meta["native_session_id"]
        if not (text(task) and text(session_id)):
            return [self._missing(ingest, phase, meta, "unknown_collection_error", "native report task/session identity is invalid")]
        scope = (session_id, "main") if provider == "kimi" else (session_id,)

        def parse():
            copies = session.get("copies", [])
            key = provider, session_id
            prior = self.native.get(key)
            require(not prior or prior[:2] == (phase[:2], task), "native session is assigned to a different run or task")
            require(prior or session.get("prior_prefix_verified") is not True,
                    "unknown_missing_phase_baseline: select the prior native phase original before this phase")
            baseline, bindings = prior[2:] if prior else (b"", {})
            if provider == "kimi":
                source, raw = self.evidence.original(copies, base, task, KIMI_WIRE_NAMES.__contains__,
                                                     "unknown_no_native_original: no unique task-bound native copy")
                _, state_raw = self.evidence.original(copies, base, task, lambda name: name == "state.json",
                                                      "Kimi native session state copy is missing")
                state = load_json(state_raw)
                require(isinstance(state, dict) and state.get("id") == session_id, "native session identity differs from report")
            else:
                source, raw = self.evidence.dsh_original(copies, base, task, session_id, baseline)
            log, through, issues = scan_native(kind, raw)
            require(provider == "kimi" or log.session == session_id, "native session identity differs from report")
            prefix = _prefix(raw, baseline, "native phase original is not an exact prefix; delta unknown")
            bindings = self._bindings(provider, task, session, log.turns, known, bindings)
            batch = Batch(kind, scope, source, raw, [u for turn in log.turns for u in turn.units], through, issues)
            boundary = len(baseline)
            frontier = {"source": source, "decoded_sha256": sha(raw), "prior_prefix_sha256": prefix,
                        "prior_line_count": baseline.count(b"\n")}
            if provider == "dsh" and log.schema is not None:
                frontier["native_format_version"] = log.schema
            windows = []
            for turn in log.turns:
                public = bindings.get(turn.turn)
                new, roles = _split(turn.units, boundary, select=public is not None)
                if not new and not any(line.end > boundary for line in (*turn.boundaries, *turn.requests)):
                    continue
                row = self._native_window(meta, turn, public, new, frontier, session, issues, boundary)
                proof = {"prompt_sha256": sha(turn.text.encode()) if turn.text is not None else None}
                if row["accounting_status"] == "complete" and turn.complete:
                    proof["completed_turn"] = True
                windows.append((row, roles, proof))
            if not windows and (issues or not prior):
                raise ValueError(issues[0].reason if issues else "selected native source has no turn evidence")
            if not issues:
                self.native[key] = phase[:2], task, raw, bindings
            return batch, windows

        return self._capture(ingest, phase, meta, kind, scope, parse)

    @staticmethod
    def _bindings(provider, task, session, turns, known, prior):
        key, fields = ("native_turn_id", "mcp") if provider == "kimi" else ("native_turn", None)
        by_turn, reverse = dict(prior), {value: turn for turn, value in prior.items()}
        turns = {turn.turn: turn for turn in turns}
        for entry in session.get("prompt_bindings", []):
            values = entry[fields] if fields else entry
            native_id, public = entry.get(key), tuple(values.get(k) for k in IDS)
            require(type(native_id) in (str, int) and public[0] == task and (provider, *public) in known,
                    "native prompt binding lacks matching public task/operation/turn evidence")
            turn = turns.get(native_id)
            require(turn is not None and turn.text is not None, "native prompt turn does not exist or is ambiguous")
            require(sha(turn.text.encode()) == entry.get("prompt_sha256"), "native prompt digest differs from public binding manifest")
            require(by_turn.setdefault(native_id, public) == public and reverse.setdefault(public, native_id) == native_id,
                    "native turn has conflicting operation bindings")
        return by_turn

    def _native_window(self, meta, turn, public, units, frontier, session, issues, boundary):
        provider, source = meta["provider"], frontier["source"]
        dsh = provider == "dsh"
        problems = (*issues, *turn.problems)
        reasons = [p.reason for p in problems] + list(session.get("unknown_limits", []))
        if public is None:
            reasons.append("unknown_binding: native turn lacks public operation/turn association")
        if session.get("exact_total_available") is False and not reasons:
            reasons.append("unknown_unsettled: retained native report marks this session incomplete")
        complete = public is not None and bool(turn.units) if dsh else turn.complete and not reasons
        amounts = token_totals(units, complete=complete)
        if complete and not units:
            amounts = dict.fromkeys(amounts, 0)
        requests = [line.number for line in turn.requests if line.end > boundary]
        streams = [s for s in turn.streams if s["line"] > frontier["prior_line_count"]]
        observed = "total_tokens" if dsh else "output_tokens"
        counts = {**REQUEST_COUNTS, "complete_model_streams": sum(s["complete"] for s in streams),
                  "reported_usage_records": sum(u.state != "conflict" and u.parts.get(observed) is not None for u in units)}
        counts["native_persisted_attempt_settlements" if provider == "dsh" else "native_model_request_records"] = len(requests)
        terminal = turn.terminal
        terminal_records = [{"line": terminal.number, "source_ref": terminal.reference(source),
                             "at": utc(terminal.value.get("finishedAt", terminal.value.get("time")))}] if terminal else []
        row = _row({**meta, **dict(zip(IDS, public or (meta["task_id"], None, None))), "native_turn": turn.turn,
                    "unknown_limits": list(dict.fromkeys(reasons)) if dsh else [],
                    "model_returns_observed": sum(u.parts.get("total_tokens") is not None for u in units), "request_counts": counts,
                    "phase_frontier": "exact_original_prefix" if boundary else "retained_session_start",
                    "original_frontier": {**frontier, "new_usage_lines": [u.lines[0].number for u in units],
                                          "new_request_or_attempt_lines": requests, "new_stream_records": streams},
                    "original_terminal": {"status": "recorded" if terminal else "unknown_missing_original_terminal",
                                          "records": terminal_records},
                    "unpriced_usage_records": [p.describe(source) for p in turn.problems if p.line is not None]},
                   amounts, reasons, status="unknown_binding" if turn.complete and public is None else "unknown_unsettled")
        if provider == "dsh" or provider in self.pricing.models:
            row["pricing"] = _prices(self.pricing, provider, units, source, incomplete=not complete)
        return row

    def _delegates(self, ingest, phase, base, references, facts, known):
        task_only = (None, None)
        pending = defaultdict(set)
        for provider, task, operation, turn in facts["bindings"]:
            pending[provider, task].add((operation, turn))
        for key in facts["tasks"]:
            pending.setdefault(key, {task_only})
        for ref in references:
            ref = ref if isinstance(ref, dict) else {}
            provider = provider_name(ref.get("provider"))
            meta = {"provider": provider, "task_id": None, "source": ref.get("path")}
            try:
                require(provider in NATIVE, "invalid native report selection")
                name, raw = self.evidence.open(ref["path"], base)
                report_base = (self.evidence.root / name).parent
                sessions = load_json(raw).get("sessions")
                require(isinstance(sessions, list) and sessions, "no session selected in native report")
            except EVIDENCE_ERRORS as exc:
                targets = [key for key in sorted(pending) if key[0] == provider]
                for key in targets or [(provider, None)]:
                    ids = pending.pop(key, set())
                    operation, turn = next(iter(ids)) if len(ids) == 1 else (None, None)
                    row = {**meta, "task_id": key[1], "operation_id": operation, "turn_id": turn}
                    yield self._missing(ingest, phase, row, "unknown_collection_error", str(exc))
                continue
            for session in sessions:
                session = session if isinstance(session, dict) else {}
                task = session.get("task_id")
                identity = {**meta, "task_id": task, "native_session_id": session.get("native_session_id")}
                captured = self._native_session(ingest, phase, report_base, identity, session, known)
                yield from captured
                if not text(task):
                    continue
                key = provider, task
                if any(row["accounting_status"] == "unknown_collection_error" for row in captured):
                    pending.pop(key, None)
                elif key in pending:
                    pending[key].difference_update((row["operation_id"], row["turn_id"]) for row in captured)
                    pending[key].discard(task_only)
        for (provider, _), (owner, task, _, by_turn) in self.native.items():
            key = provider, task
            if owner == phase[:2] and key in pending:
                pending[key].difference_update(ids[1:] for ids in by_turn.values())
                pending[key].discard(task_only)
        for (provider, task), ids in sorted(pending.items()):
            for operation, turn in sorted(ids):
                meta = {"provider": provider, "task_id": task, "operation_id": operation, "turn_id": turn}
                target = "turn" if turn else "task"
                yield self._missing(ingest, phase, meta, "unknown_no_selected_native_original",
                                    f"no selected original for the observed native {target}")

    def build(self, ingest=None):
        runs, projects = [], defaultdict(list)
        for phase, (item, base, fields, facts, known) in self.phases.items():
            run = {**dict(zip(PHASE, phase)), "kind": item["kind"], **fields}
            callers = [row for ref in item.get("caller", []) for row in self._caller(ingest, phase, base, ref, facts)]
            if not callers:
                callers = [self._missing(ingest, phase, {"provider": "codex", "caller_session_id": facts["thread"]},
                                         "unknown_no_selected_caller_original", "no selected original for the observed caller")]
            delegates = list(self._delegates(ingest, phase, base, item.get("native_reports", []), facts, known))
            for row in (*callers, *delegates):
                row.update(zip(PHASE, phase))
            run.update(caller_usage=callers, delegated_usage=delegates)
            runs.append(run)
            projects[phase[0]].append(run)
        sources = sorted(self.evidence.sources.values(), key=lambda source: source["path"])
        return {**_report("manifest", {"manifest": self.reference}, sources, self.pricing),
                "runs": runs, "projects": {key: _totals(projects[key]) for key in sorted(projects)}, "totals": _totals(runs)}


def _totals(runs):
    delegates = defaultdict(list)
    for run in runs:
        for row in run["delegated_usage"]:
            delegates[row["provider"] or "unknown"].append(row)
    return {"caller": totals([row for run in runs for row in run["caller_usage"]]),
            "delegates_by_provider": {key: totals(delegates[key]) for key in sorted(delegates)},
            **{key: sum(run["call_summary"][key] for run in runs) for key in ("observed_calls", "observed_errors")}}
