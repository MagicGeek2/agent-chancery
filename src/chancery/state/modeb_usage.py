"""Project qualified native metering onto the Mode B usage ledger."""

from dataclasses import replace
from datetime import datetime
from hashlib import sha256

from chancery.common import fingerprint

from .modeb_schema import load_json
from .modeb_store import UsageResult, UsageUnit, read_usage_basis, resolve_ref


_PART_NAMES = {
    "cache_read_tokens": "cache_read_input_tokens",
    "cache_write_tokens": "cache_write_input_tokens",
    "reasoning_output_tokens": "reasoning_tokens",
    "cache_write_5m_tokens": "cache_creation_5m_input_tokens",
    "cache_write_1h_tokens": "cache_creation_1h_input_tokens",
}
_CODEX_PARTS = {
    "totalTokens": "total_tokens", "inputTokens": "input_tokens", "outputTokens": "output_tokens",
    "cachedInputTokens": "cached_input_tokens", "cacheWriteInputTokens": "cache_write_input_tokens",
    "reasoningOutputTokens": "reasoning_tokens",
}
_COUNTED = {"observed", "settled", "partial"}


def usage_stream(provider, home, session):
    return f"{provider}:{fingerprint([home, session])}"


def native_counts(parts):
    return {_PART_NAMES.get(key, key): count for key, count in parts.items() if count is not None}


def codex_counts(parts):
    counts = {"cacheWriteInputTokens": 0, **parts}
    return {name: counts[key] for key, name in _CODEX_PARTS.items()}


def pending_usage(ref, stream, *, reason="native_usage_pending", revision=0, state="pending", next_due_us=None):
    return UsageUnit(stream, ref.turn_id, "scan", "provider", state, revision,
                     basis={"provider": ref.provider, "reason": reason}, ref=ref, next_due_us=next_due_us)


def queue_dsh_usage(tx, ref, stream, due):
    previous = tx._db.execute("""
        SELECT state,revision FROM usage_ledger WHERE stream=? AND unit_key=?
    """, (stream, f"scan:{ref.turn_id}")).fetchone()
    if previous is None or previous["state"] != "settled":
        tx.apply_usage(pending_usage(ref, stream, revision=0 if previous is None else previous["revision"] + 1,
                                     next_due_us=due))


def turn_usage(db, ref):
    resolved = resolve_ref(db, ref)
    rows = db.execute("""
        SELECT l.stream,l.unit_key,l.kind,l.source_kind,l.state,l.revision,l.model,l.native_us,
               l.next_due_us,l.parts,l.basis
        FROM operation o JOIN usage_ledger l ON l.op=o.id
        WHERE o.operation_id=? AND l.kind IN ('unit','scan')
        ORDER BY l.kind,l.stream,l.unit_key
    """, (resolved.ref.operation_id,))
    units, scans = [], []
    totals = {}
    for row in rows:
        parts = load_json(row["parts"])
        basis = read_usage_basis(row["basis"], parts, resolved.ref.turn_id, resolved.ref.provider)
        item = {**dict(row), "parts": parts, "basis": basis}
        if row["kind"] == "unit":
            units.append(item)
            if row["state"] in _COUNTED:
                for name, amount in parts.items():
                    totals[name] = totals.get(name, 0) + amount
        else:
            scans.append(item)
    states = {item["state"] for item in units}
    if "conflict" in states:
        state = "conflict"
    elif totals:
        state = "settled" if states == {"settled"} else "partial"
    elif scans:
        state = "unknown" if all(item["state"] == "unknown" for item in scans) else scans[-1]["state"]
    else:
        state = "pending"
    return {"state": state, "parts": totals, "units": units, "scans": scans}


class ModeBUsage:
    def __init__(self, state):
        self.state = state

    def apply(self, unit, *, tx=None):
        if tx is None:
            if (unit.cumulative_key is not None and unit.kind == "unit"
                    and type(unit.revision) is int and 0 <= unit.revision < 2**63
                    and all(type(count) is int and 0 <= count < 2**63 for count in unit.counts.values())):
                with self.state.read() as db:
                    previous = db.execute("""
                        SELECT l.*,o.operation_id,t.task_id,t.provider,b.turn_id FROM usage_ledger l
                        LEFT JOIN operation o ON o.id=l.op LEFT JOIN task t ON t.id=o.task
                        LEFT JOIN turn b ON b.op=o.id
                        WHERE l.stream=? AND l.unit_key=?
                    """, (unit.stream, f"unit:{unit.unit_key}")).fetchone()
                if previous is not None:
                    parts = load_json(previous["parts"])
                    basis = read_usage_basis(previous["basis"], parts, previous["turn_id"], previous["provider"])
                    ref = unit.ref
                    owner = (ref.task_id, ref.operation_id, ref.provider, ref.turn_id) if ref is not None else (None,)*4
                    old_ev = basis.get("evidence", {})
                    old_dims = old_ev.get("billing_dimensions", old_ev.get("dimensions"))
                    new_dims = unit.basis.get("billing_dimensions", unit.basis.get("dimensions"))
                    if ((previous["task_id"], previous["operation_id"], previous["provider"], basis["turn_id"]) == owner
                            and previous["source_kind"] == unit.source_kind and previous["state"] == unit.state
                            and previous["model"] == unit.model and previous["native_us"] == unit.native_us
                            and basis.get("cumulative_key") == unit.cumulative_key
                            and old_ev.get("source_id") == unit.basis.get("source_id")
                            and old_ev.get("time_basis") == unit.basis.get("time_basis")
                            and old_dims == new_dims
                            and basis.get("counts") == dict(unit.counts)):
                        return UsageResult(previous["state"], previous["revision"],
                                           dict.fromkeys(parts, 0), False)
            with self.state.write(expected_generation=self.state.generation) as tx:
                return self.apply(unit, tx=tx)
        result = tx.apply_usage(unit)
        if not result.applied:
            # A replay reports its incremental effect. The stored contribution
            # stays available from turn_usage or the scope's selected units.
            return replace(result, contribution=dict.fromkeys(result.contribution, 0))
        return result

    def turn(self, ref):
        with self.state.read() as db:
            return turn_usage(db, ref)

    def apply_batch(self, batch, *, scopes=(), bindings=None):
        """Import independently verified units using the existing native parsers' DTOs."""
        from chancery.usage.source import PROVIDERS

        bindings = bindings or {}
        provider = PROVIDERS[batch.kind]
        stream = usage_stream(provider, batch.kind, batch.scope)
        results = {}
        units = {unit.key for unit in batch.units}
        for window in scopes:
            if not window.roles.keys() <= units or set(window.roles.values()) - {"baseline", "selected"}:
                raise ValueError("Usage scope references a unit outside the selected source")
        with self.state.write(expected_generation=self.state.generation) as tx:
            for unit in batch.units:
                ref = bindings.get((unit.turn, unit.prompt))
                if ref is not None and (ref.provider != provider or ref.turn_id is None):
                    raise ValueError("Usage unit belongs to another Provider or lacks a turn")
                value = qualified_unit(stream, batch.kind, fingerprint(batch.scope), unit, ref)
                results[unit.key] = self.observe_original(tx, value)
            for scope in scopes:
                self.put_scope(stream, batch.kind, scope, tx=tx)
        return results

    def observe_original(self, tx, value):
        """Advance a verified source observation without counting a replay again."""
        previous = tx._db.execute("""
            SELECT l.*,t.task_id,o.operation_id,o.provider,b.turn_id
            FROM usage_ledger l LEFT JOIN operation o ON o.id=l.op LEFT JOIN task t ON t.id=o.task
            LEFT JOIN turn b ON b.op=o.id WHERE l.stream=? AND l.unit_key=?
        """, (value.stream, f"unit:{value.unit_key}")).fetchone()
        if previous is None:
            result = self.apply(value, tx=tx)
            return "conflict" if result.state == "conflict" else "inserted"
        if previous["state"] == "conflict":
            return "conflict"

        parts = load_json(previous["parts"])
        basis = read_usage_basis(previous["basis"], parts, previous["turn_id"], previous["provider"])
        ref = value.ref
        owner = (ref.task_id, ref.operation_id, ref.provider, ref.turn_id) if ref else (None,) * 4
        prior_owner = previous["task_id"], previous["operation_id"], previous["provider"], basis.get("turn_id")
        old_ev = basis.get("evidence", {})
        old_dims = old_ev.get("billing_dimensions", old_ev.get("dimensions"))
        new_dims = value.basis.get("billing_dimensions", value.basis.get("dimensions"))
        native_us_ok = None in (value.native_us, previous["native_us"]) or value.native_us == previous["native_us"]
        time_basis_ok = (
            None in (value.basis.get("time_basis"), old_ev.get("time_basis"))
            or value.basis.get("time_basis") == old_ev.get("time_basis")
        )
        dims_ok = None in (old_dims, new_dims) or old_dims == new_dims
        compatible = (owner == prior_owner and value.source_kind == previous["source_kind"]
                      and value.state != "conflict"
                      and (None in (value.model, previous["model"]) or value.model == previous["model"])
                      and native_us_ok and time_basis_ok and dims_ok
                      and all(value.counts[key] == parts[key] for key in parts.keys() & value.counts.keys()))
        if compatible:
            settled = previous["state"] == "settled"
            model = previous["model"] or value.model
            native_us = previous["native_us"] if previous["native_us"] is not None else value.native_us
            improves = (value.counts.keys() > parts.keys() or model != previous["model"]
                        or native_us != previous["native_us"]
                        or value.state == "settled" and not settled
                        or value.state == "partial" and previous["state"] == "unknown")
            if not improves and value.counts.keys() <= parts.keys():
                return "duplicate"
            if parts.keys() <= value.counts.keys():
                value = replace(value, model=model, native_us=native_us,
                                state="settled" if settled else value.state,
                                revision=previous["revision"] + 1)
                result = self.apply(value, tx=tx)
                return "conflict" if result.state == "conflict" else "enriched"
        # Submit the differing interpretation against the saved revision so
        # the transaction records a conflict while keeping the original proof.
        self.apply(replace(value, revision=previous["revision"]), tx=tx)
        return "conflict"

    def put_scope(self, stream, source_kind, scope, *, tx=None):
        selected = [f"unit:{fingerprint(key)}" for key, role in scope.roles.items() if role == "selected"]
        baseline = [f"unit:{fingerprint(key)}" for key, role in scope.roles.items() if role == "baseline"]
        binding = dict(scope.binding)
        provider = binding.get("provider")
        identity = {key: value for key, value in binding.items()
                    if key not in {"source", "path", "prefix_bytes", "prefix_sha256"}}
        key = fingerprint([scope.project, scope.run, scope.phase, identity, sorted(baseline), sorted(selected)])
        state = {"complete": "settled", "partial": "partial", "not_applicable": "not_applicable"}.get(
            scope.state, "unknown")
        unit = UsageUnit(
            stream, key, "scope", source_kind, state, 0,
            basis={"provider": provider, "project": scope.project, "run": scope.run, "phase": scope.phase,
                   "scope": binding, "baseline": sorted(baseline), "selected": sorted(selected),
                   "native_state": scope.state, "reason": list(scope.reasons)},
        )
        return self.apply(unit, tx=tx)

    def scopes(self, *, provider=None):
        with self.state.read() as db:
            rows = db.execute("""
                SELECT stream,unit_key,source_kind,state,basis FROM usage_ledger
                WHERE kind='scope' AND (? IS NULL OR json_extract(basis,'$.evidence.provider')=?)
                ORDER BY id
            """, (provider, provider))
            return [{**dict(row), "basis": load_json(row["basis"])["evidence"]} for row in rows]


def qualified_unit(stream, source_kind, source_id, unit, ref=None, *, revision=0, source_ref=None):
    """Keep accounting facts and byte commitments from a verified native unit."""
    parts = native_counts(unit.parts) if unit.state in ("counted", "complete", "settled", "partial", "observed") else {}
    if unit.state == "conflict":
        state = "conflict"
    elif parts and unit.state in ("counted", "complete", "settled"):
        state = "settled"
    else:
        state = "partial" if parts else "unknown"
    ranges = [{"byte_offset": line.offset, "byte_length": len(line.raw),
               "range_sha256": sha256(line.raw).hexdigest()} for line in unit.lines]
    at = datetime.fromisoformat(unit.at) if unit.at is not None else None
    return UsageUnit(
        stream, fingerprint(unit.key), "unit", source_kind, state, revision, parts,
        {"provider": stream.split(":", 1)[0], "source_id": source_id,
         "source_ref": {"ranges": ranges, "native_turn": unit.turn, "native_prompt": unit.prompt,
                        **({"transcript": source_ref} if source_ref is not None else {})},
         "time_basis": unit.time_basis, "native_state": unit.state, "reason": list(unit.reasons),
         "billing_dimensions": unit.dimensions, "source_status": "verified"},
        ref=ref, model=unit.model, native_us=int(at.timestamp() * 1_000_000) if at else None,
    )
