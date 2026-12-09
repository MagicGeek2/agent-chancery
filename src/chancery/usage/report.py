"""Report token amounts, price coverage, and original source references."""

from bisect import bisect_left, bisect_right
from collections import defaultdict
import json

from chancery.common import fingerprint
from chancery.state import SCHEMA_VERSION
from chancery.state.codex_extension import LEGACY_VERSION as INLINE_CODEX_VERSION, evidence_ref
from chancery.state.codex_payload import decode_payload
from chancery.state.configuration_view import model_settings
from chancery.state.v026 import OperationRef
from chancery.state.v026_store import observations
from .callers import claude_replies
from .codex import UsageSnapshot
from .ledger import _unit_from_record
from .pricing import aggregate
from .source import canonical, read_evidence, subtotal, sum_complete


SCHEMA = "agent-chancery-usage-report-v2"


def token_totals(units, *, complete):
    valid = [u for u in units if u.state != "conflict"]
    incoming = [u.parts.get("input_tokens") for u in valid]
    settled = subtotal(u.parts.get("total_tokens") for u in valid)
    return {"reported_input_tokens": sum_complete(incoming) if incoming else None,
            "reported_output_tokens": subtotal(u.parts.get("output_tokens") for u in valid),
            "reported_settled_tokens": settled, "total_tokens": settled if complete else None}


def totals(rows, *, incomplete=False):
    unknown = sum(r.get("total_tokens") is None for r in rows)
    exact = bool(rows) and not (unknown or incomplete)
    result = {"reported_settled_tokens": subtotal(r.get("reported_settled_tokens") for r in rows),
              "total_tokens": sum(r["total_tokens"] for r in rows) if exact else None,
              "accounting_status": "complete" if exact else "unknown_or_unsettled", "unknown_rows": unknown}
    prices = [r["pricing"] for r in rows if "pricing" in r]
    if prices or incomplete:
        result["pricing"] = aggregate(prices, incomplete=not exact or len(prices) != len(rows))
    return result


def price_unit(pricing, provider, unit):
    issues = unit.reasons if unit.state == "conflict" else ()
    if unit.state == "conflict" and not issues:
        raise ValueError("conflicting usage is missing its reason")
    return pricing.price(provider, unit.model, unit.at, unit.parts, unit.dimensions,
                         time_basis=unit.time_basis, issues=issues)


def _report(mode, scope, sources, pricing):
    return {"schema": SCHEMA, "mode": mode, "scope": scope, "sources": sources, "pricing_versions": pricing.versions}


def claude_report(batches, sources, problems, pricing, scope):
    rows, unpriced = defaultdict(list), list(problems)
    for (session, message), (u, refs) in claude_replies(batches).items():
        agent = u.dimensions.get("agent_id")
        cost = price_unit(pricing, "claude-code", u)
        if cost["cost_usd"] is None:
            unpriced.append({**refs[0], "message_id": message, "reason": "; ".join(cost["unknown_limits"])})
        row = {"caller_session_id": session, "message_id": message, "agent_id": agent,
               "sidechain": u.dimensions.get("sidechain", False), "timestamp": u.at, "model": u.model,
               "token_components": dict.fromkeys(u.parts) if u.state == "conflict" else dict(u.parts),
               "source_refs": refs, "issues": list(u.reasons), "pricing": cost,
               **token_totals([u], complete=u.state == "settled")}
        rows[session, agent].append(row)
    sessions = [{"caller_session_id": session, "agent_id": agent, "provider": "claude-code", "replies": group,
                 "model_replies_observed": len(group), **totals(group)} for (session, agent), group in rows.items()]
    entries = [row for group in rows.values() for row in group]
    summary = totals(entries, incomplete=bool(problems))
    return {**_report("claude", scope, sources, pricing), "account_reconciliation": "not_reconciled",
            "totals": {**summary, "model_replies_observed": len(entries)}, "sessions": sessions,
            "unpriced_records": unpriced}


_TASK_PROJECT = "COALESCE(NULLIF(t.project_key,''),t.workspace)"


def _equal(scope, **fields):
    return [f"{field}=:{key}" for key, field in fields.items() if scope[key] is not None]


def _interval(scope, start, end=None, *, unknown=True):
    bounds = [(end or start, "since", ">="), (start, "until", "<=")]
    return [(f"({column} IS NULL OR {column}{op}:{key})" if unknown else f"{column}{op}:{key}")
            for column, key, op in bounds if scope[key] is not None]


def _records(db, scope):
    where = _equal(scope, provider="r.provider", task_id="r.task_id")
    if scope.get("turn_id") is not None:
        where.append("r.turn_id=:turn_id")
    dates = _interval(scope, "r.native_at", unknown=False)
    if dates:
        dated = [" AND ".join([*where, condition]) for condition in ("r.native_at IS NULL", " AND ".join(dates))]
        slice_sql = " UNION ALL ".join(f"SELECT usage_id FROM usage_record r WHERE {part}" for part in dated)
        where = [f"r.usage_id IN ({slice_sql})"]
    if scope["project"] is not None:
        where.append(f"""r.usage_id IN (
            SELECT m.usage_id FROM usage_scope a JOIN usage_scope_record m USING(scope_key)
            WHERE a.project_key=:project AND m.role='selected'
            UNION ALL SELECT u.usage_id FROM task t JOIN usage_record u USING(task_id) WHERE {_TASK_PROJECT}=:project)""")
    where.append("""(r.task_id IS NOT NULL OR EXISTS (
        SELECT 1 FROM usage_scope_record m WHERE m.usage_id=r.usage_id AND m.role='selected'))""")
    return db.execute(f"""SELECT r.*,s.native_scope,s.source_kind,{_TASK_PROJECT} AS task_project,
        q.revision AS due_revision,z.state AS scan_state,z.scanned_revision,
        json_extract(z.detail_json,'$.native_format_version') AS native_format_version
        FROM usage_record r JOIN usage_stream s USING(source_id)
        LEFT JOIN task t USING(task_id) LEFT JOIN usage_due q USING(operation_id) LEFT JOIN usage_scan z USING(operation_id)
        WHERE {' AND '.join(where)} ORDER BY r.usage_id""", scope).fetchall()


def _related(db, records):
    scopes, refs = defaultdict(list), defaultdict(list)
    if not records:
        return scopes, refs, {}
    ids = (canonical([row["usage_id"] for row in records]),)
    for row in db.execute("""SELECT m.usage_id,m.role,a.source_id,a.project_key,a.state,a.binding_json
        FROM usage_scope_record m JOIN usage_scope a USING(scope_key)
        WHERE m.usage_id IN (SELECT value FROM json_each(?))
        AND (m.role='selected' OR a.state='complete' AND json_type(a.binding_json,'$.completed_turn')='true')
        ORDER BY m.scope_key""", ids):
        scopes[row["usage_id"]].append((row, json.loads(row["binding_json"])))
    for row in db.execute("""SELECT * FROM usage_evidence
        WHERE usage_id IN (SELECT value FROM json_each(?)) ORDER BY locator_json""", ids):
        refs[row["usage_id"]].append({**json.loads(row["locator_json"]), "sha256": row["body_sha256"],
                                    **{k: row[k] for k in ("file_rel", "prefix_bytes", "prefix_sha256")}})
    turn_ids = list(dict.fromkeys(row["turn_id"] for row in records if row["turn_id"] is not None))
    native = {turn_id: json.loads(proof).get("native", []) for turn_id, proof in db.execute(
        "SELECT turn_id,evidence_json FROM usage_turn_binding WHERE turn_id IN (SELECT value FROM json_each(?))",
        (canonical(turn_ids),),
    )}
    return scopes, refs, native


def _pending(db, scope):
    where = _equal(scope, provider="t.provider", task_id="t.task_id", project=_TASK_PROJECT)
    if scope.get("turn_id") is not None:
        where.append("b.turn_id=:turn_id")
    where += _interval(scope, "q.notified_at", unknown=False)
    rows = db.execute(f"""SELECT q.operation_id,t.task_id,t.provider,b.turn_id,q.notified_at,z.state,z.detail_json,
        {_TASK_PROJECT} AS project FROM usage_due q JOIN operation o USING(operation_id)
        JOIN task t ON t.task_id=o.task_id LEFT JOIN usage_scan z USING(operation_id)
        LEFT JOIN turn local_turn ON local_turn.operation_id=q.operation_id
        LEFT JOIN usage_turn_binding b ON b.turn_id=local_turn.turn_id
        WHERE {' AND '.join(['1', *where])}
        AND (z.state IS NULL OR z.state NOT IN ('complete','not_sent') OR z.scanned_revision < q.revision)""", scope)
    for row in rows:
        yield {**{k: row[k] for k in ("task_id", "operation_id", "turn_id", "provider", "project")},
               "native_at": row["notified_at"],
               "reported_settled_tokens": None, "total_tokens": None, "state": row["state"] or "pending",
               "detail": json.loads(row["detail_json"] or "{}")}
    if scope["task_id"] is not None or scope.get("turn_id") is not None:
        return
    provider = "COALESCE(s.provider,json_extract(a.binding_json,'$.provider'))"
    where = _equal(scope, project="a.project_key", provider=provider)
    where += _interval(scope, "json_extract(a.binding_json,'$.since')", "json_extract(a.binding_json,'$.until')")
    where.append("""a.state<>'complete' AND NOT EXISTS (
        SELECT 1 FROM usage_scope_record m WHERE m.scope_key=a.scope_key AND m.role='selected')""")
    for row in db.execute(f"""SELECT a.*,{provider} AS provider FROM usage_scope a LEFT JOIN usage_stream s USING(source_id)
        WHERE {' AND '.join(where)}""", scope):
        yield {"provider": row["provider"], "project": row["project_key"], "state": row["state"], "turn_id": None,
               "scope": json.loads(row["binding_json"]), "unknown_limits": json.loads(row["reason_json"])}


def _verify(store, refs, sources):
    verified = True
    for ref in refs:
        path, length, digest = (ref.get(key) for key in ("file_rel", "byte_length", "sha256"))
        if not isinstance(path, str) or not isinstance(digest, str) or type(length) is not int:
            verified = False
            continue
        key = path, length, digest
        if key not in sources:
            size = None
            try:
                size = len(read_evidence(store, path, length, digest))
            except (OSError, ValueError):
                pass
            sources[key] = {"path": path, "bytes": size or 0, "sha256": digest, "verified": size is not None}
        verified &= sources[key]["verified"]
    return verified


def _ledger_record(row, scopes, refs, native, sources, store, pricing, scope):
    unit = _unit_from_record(row)
    choices = [(entry, binding) for entry, binding in scopes if entry["role"] == "selected"]
    projects = sorted({p for p in (row["task_project"], *(entry["project_key"] for entry, _ in choices)) if p})
    selected_project = scope["project"]
    project = (selected_project if selected_project is not None else
               row["task_project"] or (projects[0] if len(projects) == 1 else None))
    complete_projects = {entry["project_key"] for entry, _ in choices if entry["state"] == "complete"}
    completed_turn = unit.turn is not None and any(
        entry["state"] == "complete" and entry["source_id"] == row["source_id"] and
        binding.get("completed_turn") is True and type(binding.get("native_turn")) is type(unit.turn) and
        binding["native_turn"] == unit.turn for entry, binding in scopes)
    if row["task_id"] is not None:
        completed_turn = row["due_revision"] is None or (row["scan_state"] == "complete" and
                                                         row["scanned_revision"] == row["due_revision"])
        complete_projects.clear()
    complete = completed_turn or (bool(complete_projects) if selected_project is None else project in complete_projects)
    issues = []
    if not refs:
        issues.append("no retained settlement evidence")
    if not _verify(store, refs, sources):
        issues.append("stored usage evidence missing or digest does not match")
    if row["turn_id"] is not None and (not native or not _verify(store, native, sources)):
        issues.append("stored native turn evidence missing or digest does not match")
    if unit.at is None and (scope["since"] or scope["until"]):
        issues.append("native time cannot be placed within the requested interval")
    dsh = row["provider"] == "dsh"
    report_amount = (complete and unit.state == "settled") or (dsh and (row["turn_id"] is not None or bool(choices)))
    result = {"provider": row["provider"], "native_scope": json.loads(row["native_scope"]), "native_unit_key": list(unit.key),
              **{k: row[k] for k in ("task_id", "operation_id", "turn_id", "model", "native_at", "time_basis", "state")},
              "project": project, "token_components": unit.parts, "source_refs": refs,
              "unknown_limits": [*unit.reasons, *issues],
              **token_totals([] if issues else [unit], complete=report_amount and not issues)}
    if dsh:
        result["native_format_version"] = unit.dimensions.get("native_format_version", row["native_format_version"])
    if choices:
        result["external_scopes"] = [binding for _, binding in choices]
    if native:
        result["native_turn_refs"] = native
    if row["source_kind"] in ("codex-rollout", "agy-acp"):
        result["source_kind"] = row["source_kind"]
    if pricing is None and (issues or unit.state == "conflict"):
        result["token_components"] = {}
    if not issues and pricing is not None:
        result["pricing"] = price_unit(pricing, row["provider"], unit)
    groups = projects if selected_project is None else [project]
    return result, {key: result if dsh or completed_turn or key in complete_projects else {**result, "total_tokens": None}
                    for key in groups}


def _codex_usage_limit(db, turn, outcome, original_updates, snapshot_keys):
    if not turn["terminal_kind"]:
        return "the original Codex turn has no confirmed terminal event"
    ref = outcome.get("terminal_ref")
    terminal = db.execute("""
        SELECT * FROM codex_evidence WHERE event_id=? AND task_id=? AND kind='native_record'
        """, (turn["terminal_seq"], turn["task_id"])).fetchone()
    if terminal is None or evidence_ref(terminal) != ref or (payload := decode_payload(db, terminal)) is None:
        return "usage_terminal_evidence_unverified"
    raw = json.loads(payload)
    if raw.get("method") == "thread/turns/list":
        return "usage_history_missing_final_snapshot"
    frame = raw.get("frame", {})
    params = frame.get("params", {})
    native = params.get("turn", {})
    if (terminal["connection_id"] != turn["connection_id"] or raw.get("direction") != "in"
            or raw.get("method") != "turn/completed" or frame.get("method") != "turn/completed"
            or params.get("threadId") != turn["thread_id"] or native.get("id") != turn["native_turn_id"]
            or native.get("status") != outcome.get("stop_reason")):
        return "usage_terminal_evidence_unverified"
    gap = db.execute("""
        SELECT 1 FROM codex_evidence WHERE turn_id=? AND event_id<? AND kind='observation_ended' LIMIT 1
        """, (turn["turn_id"], terminal["event_id"])).fetchone()
    if gap is not None:
        return "usage_observation_interrupted"
    last_update = max(original_updates, default=0)
    if len(original_updates) != len(snapshot_keys) or last_update >= terminal["event_id"]:
        return "usage_final_snapshot_unconfirmed"

    # An inbound update can be retained before the usage projection succeeds.
    # Inspect the remaining observed frames up to the live terminal, allowing
    # replays of already counted snapshots, including those seen before binding.
    tail = db.execute("""
        SELECT * FROM codex_evidence
        WHERE event_id>? AND event_id<? AND task_id=? AND connection_id=? AND kind='native_record'
          AND CASE WHEN json_valid(payload) THEN json_extract(payload,'$.method')='thread/tokenUsage/updated'
            AND json_extract(payload,'$.native_turn_id')=? END
        """, (last_update, terminal["event_id"], turn["task_id"], turn["connection_id"], turn["native_turn_id"]))
    for update in tail:
        if (payload := decode_payload(db, update)) is None:
            return "usage_final_snapshot_unconfirmed"
        try:
            snapshot = UsageSnapshot.from_event(json.loads(payload)["frame"]["params"])
        except (KeyError, ValueError):
            return "usage_final_snapshot_unconfirmed"
        if fingerprint(snapshot.key) not in snapshot_keys:
            return "usage_final_snapshot_unconfirmed"
    return None


def _codex_records(db, scope, sources, pricing):
    """Read the settled portions of each bound Codex turn from the extension ledger."""
    if scope["provider"] not in {None, "codex"}:
        return [], []
    where = _equal(scope, task_id="t.task_id", project=_TASK_PROJECT)
    if scope.get("turn_id") is not None:
        where.append("r.turn_id=:turn_id")
    where += _interval(scope, "COALESCE(r.terminal_at,o.accepted_at)", unknown=False)
    rows = db.execute(f"""
        SELECT o.operation_id,t.task_id,r.turn_id,r.thread_id,r.native_turn_id,r.connection_id AS turn_connection_id,r.terminal_kind,
            r.terminal_at,r.terminal_seq,r.outcome_json,{_TASK_PROJECT} AS project,o.accepted_at,
            e.*,u.parts_json,u.issues_json,u.total_sha256
        FROM codex_task t JOIN codex_operation o USING(task_id)
        JOIN codex_action a ON a.operation_id=o.operation_id AND a.kind='prompt'
        LEFT JOIN codex_task_turn r ON r.operation_id=o.operation_id AND r.native_turn_id IS NOT NULL
        LEFT JOIN codex_usage_snapshot u ON u.turn_id=r.turn_id
        LEFT JOIN codex_evidence e ON e.event_id=u.event_id
        WHERE a.phase NOT IN ('not_sent','intent') AND {' AND '.join(['1', *where])}
        ORDER BY t.seq,o.rowid,e.event_id
        """, scope)
    turns = defaultdict(list)
    for row in rows:
        turns[row["operation_id"]].append(row)
    records, pending = [], []
    for samples in turns.values():
        first = samples[0]
        refs, parts, issues = [], [], []
        original_updates, snapshot_keys = [], set()
        for sample in samples:
            if sample["event_id"] is None:
                continue
            raw = None
            ref = evidence_ref(sample)
            payload = decode_payload(db, sample)
            verified = payload is not None
            if verified:
                original = json.loads(payload).get("native_record_ref")
                if original is not None:
                    raw = db.execute("SELECT * FROM codex_evidence WHERE event_id=? AND task_id=?",
                                     (original["event_id"], first["task_id"])).fetchone()
                    verified = raw is not None and evidence_ref(raw) == original and decode_payload(db, raw) is not None
                    ref = original
            refs.append(ref)
            sources["codex-app-server", ref["event_id"]] = {**ref, "bytes": ref["byte_length"], "verified": verified}
            if verified:
                parts.append(json.loads(sample["parts_json"]))
                issues.extend(json.loads(sample["issues_json"]))
                if raw is not None and raw["kind"] == "native_record" and raw["connection_id"] == first["turn_connection_id"]:
                    original_updates.append(raw["event_id"])
            else:
                issues.append("stored Codex usage evidence failed verification")
            snapshot_keys.add(sample["total_sha256"])
        components = {key: sum_complete(part.get(key) for part in parts) for key in {key for part in parts for key in part}}
        observed_tokens = subtotal(part.get("total_tokens") for part in parts)
        outcome = json.loads(first["outcome_json"] or "{}")
        model = outcome.get("effective_model")
        if not refs:
            issues.append("no bound Codex token usage snapshot")
        elif limit := _codex_usage_limit(db, dict(first, connection_id=first["turn_connection_id"]),
                                        outcome, original_updates, snapshot_keys):
            issues.append(limit)
        complete = components.get("total_tokens") is not None and not issues
        at = first["terminal_at"] or first["accepted_at"]
        result = {
            **{key: first[key] for key in ("task_id", "operation_id", "turn_id", "project", "thread_id", "native_turn_id")},
            "provider": "codex", "source_kind": "codex-app-server", "native_scope": [first["thread_id"]],
            "native_unit_key": [first["native_turn_id"]], "model": model, "native_at": at,
            "time_basis": "codex_event_observed", "state": "settled" if complete else "partial" if refs else "pending",
            "token_components": components, "source_refs": refs, "unknown_limits": list(dict.fromkeys(issues)),
            "reported_input_tokens": components.get("input_tokens"), "reported_output_tokens": components.get("output_tokens"),
            "reported_settled_tokens": observed_tokens, "total_tokens": components["total_tokens"] if complete else None,
        }
        if refs:
            if pricing is not None:
                result["pricing"] = pricing.price("codex", model, at, components, {}, time_basis=result["time_basis"],
                                                  issues=result["unknown_limits"])
            records.append(result)
        else:
            pending.append(result)
    return records, pending


def _ledger_entries(db, store, scope, pricing=None):
    """Select and verify the same ledger rows for all read surfaces."""
    sources, records = {}, []
    by_project = defaultdict(list)
    selection = _records(db, scope)
    scopes, refs, native = _related(db, selection)
    pending = list(_pending(db, scope))
    delegated, undecided = _codex_records(db, scope, sources, pricing)
    imported = any(row["source_kind"] == "codex-rollout" for row in selection)
    callee_threads = {row[0].lower() for row in db.execute("SELECT thread_id FROM codex_callee_thread")} if imported else set()
    for row in selection:
        usage_id = row["usage_id"]
        record, projects = _ledger_record(row, scopes[usage_id], refs[usage_id], native.get(row["turn_id"]),
                                          sources, store, pricing, scope)
        if record.get("source_kind") == "codex-rollout" and record["native_scope"][0].lower() in callee_threads:
            record.update(state="conflict", total_tokens=None, reported_settled_tokens=None)
            record["unknown_limits"].append("the imported Codex thread also has delegated usage evidence")
            record.pop("pricing", None)
            projects = dict.fromkeys(projects, record)
        records.append(record)
        for project, entry in projects.items():
            by_project[project].append(entry)
    records.extend(delegated)
    pending.extend(undecided)
    dsh_with_usage = {entry["operation_id"] for entry in records
                      if entry["provider"] == "dsh" and entry["total_tokens"] is not None and entry["operation_id"]}
    pending = [entry for entry in pending if entry.get("operation_id") not in dsh_with_usage]
    for record in delegated:
        by_project[record["project"]].append(record)
    return records, pending, sources, by_project


def ledger_report(state, pricing, scope):
    from chancery.state.modeb_store import ModeBState

    with state.read() as db:
        entries = _snapshot_entries(db, state.store, pricing, scope, modeb=isinstance(state, ModeBState))
    return _format_ledger_report(pricing, scope, *entries)


def ledger_report_at(path, pricing, scope, *, requested=None):
    """Read ledger data and its generation from the same read-only cut."""
    from chancery.state import StateError, _validated_root
    from chancery.state.classify import (
        MODEB_FORMAT, RootClassification, classify_root, classify_snapshot, select_generation,
    )
    from chancery.state.readonly import read_snapshot

    root = _validated_root(path)

    def read_entries(db):
        selected = select_generation(RootClassification(root, **classify_snapshot(db)), requested)
        if selected == "schema-3":
            raise StateError("Schema 3 requires an explicit state migrate into a new root")
        if selected != MODEB_FORMAT and db.execute("SELECT version FROM codex_extension").fetchone()[0] == INLINE_CODEX_VERSION:
            raise StateError("The inline Codex evidence layout requires an explicit state migrate into a new root")
        return _snapshot_entries(db, root / "store", pricing, scope, modeb=selected == MODEB_FORMAT)

    try:
        entries = read_snapshot(root, read_entries, private=True, require_wal=True)
    except FileNotFoundError:
        classification = classify_root(root)
        select_generation(classification, requested)
        if classification.kind not in {"empty", "legacy_bootstrap"}:
            raise
        entries = [], [], {}, defaultdict(list)
    return _format_ledger_report(pricing, scope, *entries)


def _snapshot_entries(db, store, pricing, scope, *, modeb):
    if modeb:
        from .modeb import ledger_entries

        return ledger_entries(db, scope, pricing)
    records, pending, sources, by_project = _ledger_entries(db, store, scope, pricing)
    _add_turn_configurations(db, records, pending)
    return records, pending, sources, by_project


def _format_ledger_report(pricing, scope, records, pending, sources, by_project):
    groups = {key: defaultdict(list) for key in ("date", "project", "provider", "task")}
    groups["project"] = by_project
    rows = records + pending
    for entry in rows:
        for key, field in (("date", "native_at"), ("provider", "provider"), ("task", "task_id")):
            if entry.get(field) is not None:
                groups[key][entry[field][:10] if key == "date" else entry[field]].append(entry)
        if source_kind := entry.get("source_kind"):
            groups.setdefault("source_kind", defaultdict(list))[source_kind].append(entry)
    dates = sorted(groups["date"])
    for entry in pending:
        if entry["project"] is not None:
            groups["project"][entry["project"]].append(entry)
        if binding := entry.get("scope"):
            first, last = (binding.get(key) for key in ("since", "until"))
            start, end = bisect_left(dates, (first or "")[:10]), bisect_right(dates, (last or "~")[:10])
            for day in dates[start:end]:
                groups["date"][day].append(entry)
    return {**_report("ledger", scope, list(sources.values()), pricing),
            "totals": totals(rows), "records": records, "pending": pending,
            "groups": {key: {group: totals(values) for group, values in found.items()} for key, found in groups.items()}}


def _add_turn_configurations(db, records, pending):
    from chancery.tasks.records import answer_facts, business_outcome, turn_row

    # Configuration can be known for the operation before its usage is bound.
    views = {}
    for row in (*records, *pending):
        if row.get("operation_id") is None:
            continue
        operation = OperationRef(row["provider"], row["task_id"], row["operation_id"])
        if operation not in views:
            turn = turn_row(db, operation.operation_id, operation.provider)
            if turn is None or turn["task_id"] != operation.task_id:
                continue
            answer = answer_facts(db, operation.provider, turn)
            business = business_outcome(db, operation.provider, operation.task_id, operation.operation_id, answer,
                                        terminal=turn["terminal_kind"] is not None)
            turn_id = turn["turn_id"]
            view = {"turn_configuration": observations.configuration(db, operation, turn_id), **answer}
            if business is not None:
                view["business_outcome"] = business
            views[operation] = turn_id, view
        turn_id, view = views[operation]
        if row.get("turn_id") in (None, turn_id):
            row.update(view)


def _public_usage(entry):
    components = entry.get("token_components", {})
    public_components = {
        key: value if value is not None else "unknown" for key, value in components.items()
    }
    for key in ("input_tokens", "cache_read_tokens", "output_tokens", "reasoning_output_tokens", "total_tokens"):
        public_components.setdefault(key, "unknown")
    reasons = entry.get("unknown_limits", (entry.get("detail") or {}).get("reasons", []))
    return {
        "settlement": entry["state"], "unknown_limits": reasons,
        "token_components": public_components,
        "total_tokens": entry["total_tokens"] if entry["total_tokens"] is not None else "unknown",
        "reported_settled_tokens": entry.get("reported_settled_tokens"),
        **({"native_format_version": entry["native_format_version"]} if "native_format_version" in entry else {}),
        **({"source_refs": entry["source_refs"]} if "source_refs" in entry else {}),
    }


def task_usage(db, store, task, turn_id=None):
    from chancery.tasks.records import answer_facts, business_outcome

    provider, task_id = task["provider"], task["task_id"]
    scope = {"provider": provider, "task_id": task_id, "turn_id": turn_id,
             "project": None, "since": None, "until": None}
    records, pending, _, _ = _ledger_entries(db, store, scope)
    bound, unbound = defaultdict(list), []
    for row in (*records, *pending):
        if row.get("turn_id") is not None:
            bound[row["turn_id"]].append(row)
        else:
            unbound.append({"operation_id": row.get("operation_id"), "turn_id": None, **_public_usage(row)})

    if provider == "codex":
        query = """SELECT r.*,o.kind
                   FROM codex_task_turn r JOIN codex_operation o USING(operation_id)
                   WHERE r.task_id=:task_id {selection} ORDER BY r.session_prompt_seq"""
    else:
        query = """SELECT r.*,b.native_turn_json AS native_turn_id,o.kind
                   FROM turn r JOIN operation o USING(operation_id) LEFT JOIN usage_turn_binding b USING(turn_id)
                   WHERE r.task_id=:task_id {selection} ORDER BY r.rowid"""
    startup = json.loads(task["startup_json"])
    shared = db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
    turns = []
    for row in db.execute(query.format(selection="AND r.turn_id=:turn_id" if turn_id is not None else ""), scope):
        outcome = json.loads(row["outcome_json"])
        entries = bound.get(row["turn_id"], [])
        native_id = row["native_turn_id"]
        if provider == "agy":
            native_id = None
        elif provider != "codex" and native_id is not None:
            native_id = json.loads(native_id)
        head = {
            "turn_id": row["turn_id"], "native_turn_id": native_id if native_id is not None else "unknown",
        }
        answer = answer_facts(db, provider, row, outcome)
        head.update(answer)
        configuration = {}
        if shared:
            operation = OperationRef(provider, task_id, row["operation_id"])
            configuration = head["turn_configuration"] = observations.configuration(db, operation, row["turn_id"])
        if business := business_outcome(db, provider, task_id, row["operation_id"], answer,
                                        terminal=row["terminal_kind"] is not None, shared=shared):
            head["business_outcome"] = business
        head.update(model_settings(configuration, startup, outcome, first=row["kind"] == "dispatch"))
        if len(entries) > 1:
            head["records"] = [_public_usage(entry) for entry in entries]
        else:
            head.update(_public_usage(entries[0] if entries else {
                "state": "unknown", "total_tokens": None, "unknown_limits": ["no bound usage record"],
            }))
        if reroutes := outcome.get("model_reroutes"):
            head["model_reroutes"] = reroutes
        turns.append(head)
    return {"turns": turns, "unbound": unbound}
