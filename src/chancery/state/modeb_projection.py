"""Mode B's unified read snapshot and the semantic turn write barriers."""

from copy import deepcopy
from dataclasses import asdict
from datetime import UTC, datetime
import sqlite3
from threading import Lock
import time

from chancery.agents.models import model_catalog_path
from chancery.agents.subject import turn_subject
from chancery.common import ToolError, decode_cursor, encode_cursor, fingerprint, is_utf8
from chancery.hosts.render import DIAGNOSTICS_READ_HINT, diagnostics_read_entry, interaction_hint, wait_entry
from chancery.permissions.modeb import interaction_heads, read_permission
from chancery.policy import gate
from chancery.policy.presentation import capacity_error
from chancery.providers import EXECUTOR_PROVIDERS

from . import StateError, write_busy
from .modeb_schema import load_json, read_meta
from .modeb_store import (
    AdmissionConflict, CapacityLimits, ModeBError, NativeBinding, ProviderLimit, Ref, _Capacity, action_attempts,
    prepare_answer, read_answer_page,
    read_turn_binding, read_turn_config, read_turn_transcript, resolve_ref, steer_scope, steer_status,
)
from .modeb_usage import pending_usage, queue_dsh_usage, turn_usage, usage_stream
from .transcript import NativeSources, SourceRef, SourceUnavailable, SummaryTranscript
from .types import Capacity, CapacityOwner, OperationRef


_HEAD = """
    SELECT t.task_id,t.provider,t.workspace,t.project_key,t.owner_id,t.owner_epoch,t.revision,t.created_us,
        coalesce(ans.chars,0) AS answer_characters,t.startup,t.head,t.session_scope,t.id AS task_key,o.operation_id,o.kind,o.accepted_us,o.request_key,o.selection,o.receipt,
        o.business,o.facts,o.is_current,o.active,b.turn_id,b.connection_id,b.owner_epoch AS turn_epoch,
        b.binding,b.config,b.native_scope,b.prompt_seq,b.attribution,b.terminal_kind,b.terminal_basis,b.terminal_us,
        b.progress,b.last_seq,
        c.state AS capacity_state,c.basis AS release_basis,p.phase AS prompt_phase,
        json_extract(c.proof,'$.writer_exit_basis') AS writer_exit_basis,
        EXISTS(SELECT 1 FROM action a WHERE a.op=o.id AND a.kind='cancel'
               AND a.phase IN ('sent','confirmed')) AS cancel_requested,
        (SELECT phase FROM action a WHERE a.task=t.id AND a.kind='close' ORDER BY a.id DESC LIMIT 1) AS close_phase,
        EXISTS(SELECT 1 FROM action a LEFT JOIN operation ao ON ao.id=a.op
               WHERE a.task=t.id AND a.kind='attach'
                 AND (coalesce(json_extract(a.intent,'$.arguments.command'),'')='session/new'
                      OR coalesce(json_extract(a.intent,'$.scope'),'') LIKE '%:session/new:%')
                 AND a.phase IN ('attempting','sent','unknown','confirmed')
                 AND NOT (
                     coalesce(json_extract(ao.facts,'$.startup_native_session.cleanup'),'')='confirmed'
                     AND coalesce(json_type(ao.facts,'$.startup_native_session.connection_id'),'')='text'
                     AND length(coalesce(json_extract(ao.facts,'$.startup_native_session.connection_id'),''))>0
                     AND instr(coalesce(json_extract(a.intent,'$.scope'),''),
                               coalesce(json_extract(ao.facts,'$.startup_native_session.connection_id'),'')||':session/new:')=1
                 )) AS unconfirmed_startup_session
    FROM task t JOIN operation o ON o.task=t.id AND o.provider=t.provider
    LEFT JOIN turn b ON b.op=o.id
    LEFT JOIN answer_blob ans ON ans.op=o.id
    LEFT JOIN capacity c ON c.op=o.id
    LEFT JOIN action p ON p.op=o.id AND p.scope_key='prompt:'||o.id
"""
_PAGE_FIELDS = ("text", "offset", "next_offset", "total_characters", "eof", "snapshot_sha256")
_TERMINAL_PROGRESS = {"completed", "failed", "cancelled", "interrupted", "closed", "stopped"}


def ref_for(row):
    return Ref(row["task_id"], row["operation_id"], row["turn_id"], row["provider"])


def native_binding(row):
    binding = read_turn_binding(row)
    return NativeBinding(binding["home"], binding["session_id"], row["connection_id"], row["turn_epoch"],
                         row["prompt_seq"], load_json(row["native_turn"]) if row["native_turn"] else None,
                         binding.get("prompt_rpc_id"), binding.get("client_user_message_id"),
                         binding.get("basis"), row["turn_id"], binding.get("writer_process_identity"))


def configuration_binding(row):
    if row["turn_id"] is None:
        return {}
    binding = read_turn_binding(row)
    if row["provider"] == "codex":
        return {"thread_id": binding["session_id"]}
    return {"session_id": binding["session_id"], "session_start_method": binding.get("basis")}


def identity(ref):
    return asdict(ref)


def usage_readback(db, row, *, configuration=None, attribution=None, business_outcome=None, root=None):
    ref = ref_for(row)
    if configuration is None:
        configuration = read_turn_config(row["config"], row["selection"], ref.operation_id, row["connection_id"])
        plan = load_json(row["selection"]).get("settings", {})
        configuration.update(_configuration_gate(
            row, plan, configuration, override_path=model_catalog_path(root) if root is not None else None))
        (configuration.get("effective") or {}).pop("program", None)
    if attribution is None or business_outcome is None:
        progress = load_json(row["progress"]) or {}
    if attribution is None:
        attribution = _answer_attribution(row, progress)
    if business_outcome is None:
        business_outcome = row["business"]
        if row["terminal_kind"] is None and progress.get("stage", {}).get("native_history"):
            business_outcome = "unknown"
    return {**turn_usage(db, ref), **identity(ref),
            "turn_configuration": {**configuration, **configuration_binding(row)},
            "answer_attribution": attribution, "business_outcome": business_outcome,
            "final": attribution.get("final") is True}


def _configuration_gate(row, plan, configuration, *, override_path=None):
    if "capability" not in plan:
        return {}
    failure = load_json(row["facts"]).get("outcome_basis", {}).get("reason")
    return gate.evidence(plan, configuration.get("effective"), failure=failure, provider=row["provider"],
                         override_path=override_path)


def _answer_attribution(row, progress):
    attribution = load_json(row["attribution"]) if row["attribution"] is not None else {}
    if not attribution.get("final") and progress.get("unassigned"):
        return {"state": "unknown", "reason": "native_message_id_absent",
                "first_unassigned_native_record_ref": progress["unassigned"]}
    return attribution


def dsh_journal_diagnostic(facts):
    basis = load_json(facts or "{}").get("outcome_basis", {})
    if basis.get("reason") == "bound_native_turn_error" and basis.get("source") == "dsh-v4":
        return {"code": basis["reason"], "native_record_ref": basis["source_ref"]}
    return {}


def delegation_fields(row):
    plan = load_json(row["facts"] or "{}").get("delegation")
    if plan is None and "startup" in row.keys():
        plan = load_json(row["startup"]).get("delegation")
    if not isinstance(plan, dict):
        return {}
    public = {name: plan[name] for name in (
        "parent_task_id", "delegation_depth", "same_family", "nested_delegation",
        "origin", "state", "deliver_to",
    ) if name in plan}
    detailed = (plan.get("inject_header", True)
                or plan.get("state") not in (None, "active")
                or plan.get("origin") not in (None, "chancery_created"))
    if detailed and (grant := plan.get("grant")):
        public.update(delegation_id=grant["delegation_id"], parent_delegation_id=grant["parent_delegation_id"],
                      depth=grant["depth"], grant_summary=grant)
    result = {"delegation": public}
    if "deliver_to" in plan:
        result["escalate_to"] = (plan["deliver_to"] if plan.get("state") == "taken_over"
                                 else public.get("parent_delegation_id") or plan["deliver_to"])
    if "close_effect" in plan:
        result["close_effect"] = plan["close_effect"]
    return result


def _timestamp(value):
    return datetime.fromtimestamp(value / 1_000_000, UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def tool_error(exc):
    if isinstance(exc, AdmissionConflict):
        return ToolError("request_key_conflict", str(exc))
    details = {}
    if exc.code == "snapshot_changed":
        details["snapshot_sha256"] = exc.current_sha256
    if exc.capacity is not None:
        details["capacity"] = asdict(exc.capacity)
    return ToolError("binding_mismatch" if exc.code == "invalid_scope" else exc.code, str(exc), **details)


def capacity_limits(policy):
    concurrency = policy.concurrency
    return CapacityLimits(
        max_open=concurrency.max_open if concurrency is not None else None,
        max_active=policy.max_active or None,
        providers=tuple(ProviderLimit(name, rule.max_active, rule.first_session_burst)
                        for name, rule in concurrency.providers.items() if rule.max_active) if concurrency else (),
        # A standalone max_active cap counts all open slots. With no cap,
        # keep showing verified approvals separately from active execution.
        discount_waiting=concurrency is not None or policy.max_active is None,
    )


def policy_capacity(state, db, policy, caller):
    capacity = _Capacity(db, state, capacity_limits(policy), caller)
    # The admission store accepts positive limits only. Reports and refusals
    # must also represent a pool explicitly disabled by policy.
    if policy.max_active == 0:
        capacity.limit = 0
        capacity.totals.update(limit=0, available=0)
    if policy.concurrency is not None:
        capacity.pools = policy.concurrency.providers
    return capacity


def capacity_refusal(state, db, snapshot, provider, caller, *, stored=None):
    policy = snapshot.document
    counts = policy_capacity(state, db, policy, caller)
    if policy.concurrency is not None:
        limit, active, uncertain, details = counts.refusal(provider, snapshot.revision)
    else:
        limit, active, uncertain = (counts.totals[key] for key in ("limit", "active", "uncertain"))
        details = {"limit_scope": "global_execution", "blocked_by": ["global_execution"],
                   "provider": provider, "policy_revision": snapshot.revision}
    if stored is not None:
        details["capacity"] = asdict(stored)
    scope = details["limit_scope"]
    owners = []
    for row in db.execute("""
        SELECT t.task_id,o.operation_id,o.provider,c.started_us,c.state,
               json_extract(t.head,'$.closed') AS closed, json_extract(t.head,'$.recovering') AS recovering,
               (SELECT binding FROM turn WHERE op=o.id) AS writer_binding,
               json_extract(o.selection,'$.caller_family') AS caller_family,
               coalesce(json_extract(o.selection,'$.label'),json_extract(t.startup,'$.label')) AS label
        FROM capacity c JOIN operation o ON o.id=c.op JOIN task t ON t.id=o.task
        WHERE c.state<>'released' AND (?1 IS NULL OR o.provider=?1) ORDER BY c.started_us,c.op
    """, (provider if scope == "provider_execution" else None,)):
        ref = OperationRef(row["provider"], row["task_id"], row["operation_id"])
        unknown = row["state"] == "held_unknown"
        reason = "native_prompt_send_unknown" if unknown else None
        if not unknown and row["writer_binding"] and (row["closed"] or row["recovering"]):
            from chancery.native.process import ProcessExit, native_writer_state

            writer = load_json(row["writer_binding"]).get("writer_process_identity")
            status = native_writer_state(writer)
            reason = {ProcessExit.ALIVE: "original_native_process_alive",
                      ProcessExit.UNKNOWN: "native_process_identity_unavailable"}.get(status)
        owner = CapacityOwner(ref, row["caller_family"] or "unknown", _timestamp(row["started_us"]),
                              unknown, row["label"], reason)
        if counts.blocks_owner(scope, provider, owner):
            owners.append(owner)
    return capacity_error(Capacity(limit, active, uncertain, 0, tuple(owners), details))


def select_operation(db, task_id, *, operation_id=None, turn_id=None, provider=None):
    condition, params = ["t.task_id=?"], [task_id]
    for name, value in (("o.operation_id", operation_id), ("b.turn_id", turn_id), ("t.provider", provider)):
        if value is not None:
            condition.append(f"{name}=?")
            params.append(value)
    if operation_id is None and turn_id is None:
        condition.append("o.is_current=1")
    row = db.execute(_HEAD + " WHERE " + " AND ".join(condition), params).fetchone()
    if row is None:
        if db.execute("SELECT 1 FROM task WHERE task_id=?", (task_id,)).fetchone() is None:
            raise ToolError("task_not_found", "Task does not exist", task_id=task_id)
        raise ToolError("binding_mismatch", "Operation and turn must belong to the specified task",
                        task_id=task_id, operation_id=operation_id, turn_id=turn_id)
    return row


def _refused_operation(db, tool, args, body):
    task_id = args["task_id"]
    if tool == "respond":
        return db.execute("""
            SELECT o.operation_id,b.turn_id FROM interaction i JOIN operation o ON o.id=i.op
            JOIN task t ON t.id=o.task JOIN turn b ON b.op=i.op AND b.connection_id=i.conn
            WHERE t.task_id=? AND i.request_id=? AND i.part='request'
        """, (task_id, args["request_id"])).fetchone()
    operation_id = body.get("operation_id")
    key = args.get("request_key")
    if tool == "steer" and body.get("code") == "request_key_conflict" and isinstance(key, str):
        return db.execute("""
            SELECT o.operation_id,b.turn_id FROM action a JOIN operation o ON o.id=a.op
            JOIN task t ON t.id=o.task JOIN turn b ON b.op=o.id
            WHERE t.task_id=? AND a.kind='steer' AND a.scope_key IN (?,?)
        """, (task_id, steer_scope(key), "legacy-steer:" + key)).fetchone()
    if tool == "followup" and isinstance(key, str):
        saved = db.execute("""
            SELECT o.operation_id,b.turn_id FROM operation o JOIN task t ON t.id=o.task
            LEFT JOIN turn b ON b.op=o.id WHERE t.task_id=? AND o.kind='followup' AND o.request_key=?
        """, (task_id, key)).fetchone()
        if saved is not None or body["code"] == "request_key_conflict":
            return saved
    return select_operation(db, task_id, operation_id=operation_id, turn_id=body.get("turn_id"))


def complete_refusal(state, tool, args, body):
    from chancery.tasks.control_refs import CONTROL_TOOLS

    if not isinstance(tool, str) or tool not in CONTROL_TOOLS or not isinstance(args, dict):
        return
    task_id = args.get("task_id")
    if (not isinstance(task_id, str) or not task_id or not is_utf8(task_id)
            or body.get("task_id") not in (None, task_id)
            or tool == "followup" and body.get("reason") == "recovery_in_progress"):
        return
    body["task_id"] = task_id
    if tool == "respond":
        request_id = args.get("request_id")
        if (not isinstance(request_id, str) or not request_id or not is_utf8(request_id)
                or body.get("request_id") not in (None, request_id)):
            return
        body["request_id"] = request_id
    if body.get("operation_id") is not None and body.get("turn_id") is not None:
        return
    try:
        with state.read() as db:
            row = _refused_operation(db, tool, args, body)
    except (OSError, sqlite3.Error, StateError, ToolError, ValueError):
        return
    if row is not None:
        saved = {key: row[key] for key in ("operation_id", "turn_id") if row[key] is not None}
        if all(body.get(key) in (None, value) for key, value in saved.items()):
            body.update(saved)


def turn_record(db, ref):
    resolve_ref(db, ref)
    return db.execute("""
        SELECT b.*,b.owner_epoch AS turn_epoch,o.provider,o.operation_id,o.selection,a.sha AS answer_sha
        FROM operation o JOIN turn b ON b.op=o.id LEFT JOIN answer_blob a ON a.op=b.op WHERE o.operation_id=?
    """, (ref.operation_id,)).fetchone()


def effective_fact(row, config, name):
    fact = (config.get("effective") or {}).get(name)
    if (isinstance(fact, dict) and fact.get("level") in ("server_reported", "native_turn_config")
            and fact.get("native_ref") == {"operation_id": row["operation_id"], "connection_id": row["connection_id"]}):
        return fact
    return {}


def operation_subject(row, config, *, override_path=None):
    selection = load_json(row["selection"])
    requested = config.get("requested", selection.get("settings", {}))
    observed = (config.get("effective") or {}).get("model")
    if isinstance(observed, dict) and observed.get("reason") == "model_reroute_conflict":
        requested = {}
    fact = effective_fact(row, config, "model")
    model = fact.get("value") if fact.get("source") and row["turn_id"] and row["connection_id"] else None
    return turn_subject(row["provider"], selection.get("route_id"), requested, model, override_path=override_path)


def turn_program(row, config):
    program = effective_fact(row, config, "program").get("value")
    if isinstance(program, dict):
        return program
    legacy = load_json(row["binding"]).get("legacy") or {}
    route = legacy.get("agent_route") or {}
    program = legacy.get("program") or {}
    path = program.get("path") or route.get("path")
    if route.get("entry_id") and path:
        return {"entry_id": route["entry_id"], "path": path,
                "mode": program.get("mode") or ("acp" if row["provider"] != "codex" else None),
                "identity": legacy.get("program_identity"), "version": program.get("version")}
    return {}


def turn_model(config):
    for section in ("effective", "thread_settings"):
        fields = config.get(section)
        evidence = fields.get("model") if isinstance(fields, dict) else None
        if isinstance(evidence, dict) and evidence.get("reason") == "model_reroute_conflict":
            return {}
        if isinstance(evidence, dict) and isinstance(evidence.get("value"), str):
            return evidence
    return {}


def sent_prompt_sha(intent):
    if intent is None:
        return None
    return load_json(intent).get("arguments", {}).get("parameters", {}).get("prompt_text_sha256")


def _action_state(row):
    return {"intent": "not_started", "attempting": "unknown", "sent": "written", "confirmed": "written",
            "not_sent": "not_written", "unknown": "unknown", None: "not_started"}[row["prompt_phase"]]


def terminal_stop_reason(basis):
    return basis.get("native_state") or basis.get("reason")


def wait_complete(head):
    return not head.get("answer_pending") and (head["prompt_terminal"] or not head["in_flight"])


CODEX_CALLBACK_DIAGNOSTICS = frozenset(("unsupported_native_callback", "native_callback_unbound"))


def wait_callback_diagnostic(head):
    return (head.get("diagnostic") or {}).get("code") in CODEX_CALLBACK_DIAGNOSTICS


class ModeBProjection:
    def __init__(self, state, *, live=None, transport=None, native_sources=None, register_source_root=None):
        self.state = state
        self.live = live
        self.transport = transport
        self.sources = native_sources if native_sources is not None else NativeSources()
        self.register_source_root = register_source_root
        self.access_check = None

    def head(self, db, row, *, summary=False, snapshots=None):
        ref = ref_for(row)
        progress = load_json(row["progress"]) if row["progress"] is not None else {}
        rejected_callback = progress.get("stage", {}).get("rejected_callback")
        progress = {**progress, "source": "durable", "last_durable_seq": row["last_seq"] or 0}
        current = self.live(ref) if self.live is not None and row["is_current"] and row["active"] else None
        if current is not None and current["epoch"] != row["owner_epoch"]:
            current = None
        lease_live = current is not None
        if not lease_live and row["active"] and row["owner_id"] is not None:
            from .modeb_locks import LeaseIdentity

            head = load_json(row["head"])
            if head.get("lease") is not None:
                lease_live = self.state.active_lease_matches(
                    "task", ref.task_id, LeaseIdentity(**head["lease"]), owner_id=row["owner_id"],
                    claim_id=head.get("claim_id"),
                )
        if current is not None and (current["through_seq"] > (row["last_seq"] or 0)
                                    or current["progress"].get("phase") == "degraded"):
            progress.update(current["progress"], source="live")
        elif row["active"] and not lease_live:
            if row["owner_id"] is not None:
                progress.update(phase="interrupted", reason=progress.get("reason") or "owner_lease_unavailable")
            else:
                progress.update(phase="queued")
        progress.setdefault("phase", row["terminal_kind"] or "starting")
        progress["through_seq"] = current["through_seq"] if progress["source"] == "live" else row["last_seq"] or 0
        if isinstance(stage := progress.get("stage"), dict) and "context_usage" in stage:
            progress["context_usage"] = stage["context_usage"]
            progress["stage"] = {key: value for key, value in stage.items() if key != "context_usage"}
        if row["active"] and ref.turn_id is None and progress["phase"] == "starting":
            waiting = (time.time_ns() // 1000 - row["accepted_us"]) // 1_000_000
            if waiting >= 300:
                progress["waiting_start_seconds"] = waiting

        action, terminal = _action_state(row), row["terminal_kind"]
        writer_exit = load_json(row["writer_exit_basis"]) if row["writer_exit_basis"] is not None else None
        closed = row["close_phase"] == "confirmed" or load_json(row["head"]).get("closed") is True
        attribution = _answer_attribution(row, progress)
        observation_ended = (row["active"] and (progress["phase"] in ("interrupted", "degraded")
                                               or row["business"] == "unknown"))
        prefetched = (snapshots or {}).get("request_rows")
        request_rows = prefetched.get(ref.operation_id, ()) if prefetched is not None else None
        requests = [] if terminal or not row["active"] else interaction_heads(
            db, ref, reply_available=lease_live and row["turn_epoch"] == row["owner_epoch"] and not observation_ended,
            rows=request_rows,
        )
        pending = [item for item in requests if item["state"] in ("pending", "not_sent")
                   and not (ref.provider == "dsh" and item["kind"] == "permission")]
        answer_pending = (ref.provider == "codex" and terminal == "completed" and row["active"]
                          and attribution.get("final") is not True and lease_live)
        if closed and row["is_current"] and ref.provider in ("dsh", "grok"):
            status = "closed"
        elif answer_pending:
            status = "running"
            progress["phase"] = "answer_pending"
        elif terminal:
            status = "cancelled" if terminal in ("cancelled", "canceled", "interrupted") else terminal
        elif writer_exit:
            status = "interrupted"
            progress.update(phase=status, reason=writer_exit["reason"])
        elif row["release_basis"] == "not_sent":
            status = "failed"
        elif row["capacity_state"] == "held_unknown" or observation_ended:
            status = "unknown"
        elif pending and lease_live:
            status = "waiting_for_user" if any(x["kind"] == "question" for x in pending) else "waiting_for_approval"
        else:
            status = "running" if action == "written" else "starting"

        facts = {
            **identity(ref), **delegation_fields(row), "workspace": row["workspace"],
            "request_key": row["request_key"], "state": status,
            "in_flight": bool(row["active"]), "progress": progress,
            "prompt_terminal": terminal is not None, "terminal_kind": terminal,
            "final": attribution.get("final") is True, "answer_attribution": attribution,
            "business_outcome": row["business"], "task_closed": closed,
            "acceptance": "accepted", "write_status": action, "write_status_scope": "business_action",
            "native_prompt_send_unknown": action == "unknown", "accepted_at": _timestamp(row["accepted_us"]),
            "pending_requests": pending, "durable_revision": row["revision"],
        }
        slow_native = (current or {}).get("sampled_native") or progress.get("stage", {}).get("slow_native")
        if slow_native:
            facts["slow_native"] = slow_native
        if pending and not summary:
            from chancery.permissions.modeb import pending_detail, permission_snapshot_rows

            originals = permission_snapshot_rows(request_rows) if request_rows is not None else {}
            for item in pending:
                pending_detail(db, self.state.store, ref, item, row["workspace"], snapshot=originals.get(item["request_id"]))
                if current is not None and (current.get("native_projection_pending") or current.get("native_unframed")
                                            or current.get("native_received_seq", 0) > (row["last_seq"] or 0)):
                    item["respondable"] = False
                    item.pop("request_read", None)
                    if review := item.get("permission_review"):
                        review.update(status="review_required", reason="native_projection_pending")
                        review.pop("scope", None)
                        review.pop("respond_args", None)
        if facts.get("escalate_to"):
            for request in pending:
                request["escalate_to"] = facts["escalate_to"]
        selection = load_json(row["selection"])
        plan = selection.get("settings", {})
        facts.update(label=selection.get("label", load_json(row["startup"]).get("label")),
                     caller_family=selection.get("caller_family"), created_at=_timestamp(row["created_us"]),
                     answer_characters=(current or {}).get("answer_characters", row["answer_characters"]),
                     duration_seconds=((row["terminal_us"] - row["accepted_us"]) / 1_000_000
                                       if row["terminal_us"] else None))
        config = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
        if summary:
            from chancery.tasks.reads import _summary_configuration

            requested = plan.get("resolved", {})
            facts.update(_summary_configuration({
                **{"requested_" + key: requested.get(key) for key in ("model", "reasoning_effort")},
                **{"effective_" + key: effective_fact(row, config, key).get("value")
                   for key in ("model", "reasoning_effort")},
            }))
        if "capability" in plan and (evidence := _configuration_gate(
                row, plan, config, override_path=model_catalog_path(self.state.root))):
            facts.update(evidence)
            config.update(evidence)
        if not summary:
            facts["native_start_evidence"] = progress.pop("native_start_evidence", None) or (
                current or {}).get("native_start_evidence")
            if ref.provider != "codex":
                count = (current or {}).get("pending_record_count", 0)
                facts["projection"] = {"pending_record_count": count, "oldest_pending_received_at":
                                       (current or {}).get("oldest_pending_received_at")}
                if (count and not pending or (current or {}).get("native_unframed")) and not terminal:
                    facts["pending_requests_limitation"] = "native_projection_pending"
            elif pending and current is not None and current.get("native_projection_pending"):
                facts["projection"] = {"pending_record_count": current["pending_record_count"],
                                       "oldest_pending_received_at": None}
                facts["pending_requests_limitation"] = "native_projection_pending"
                facts["read"] = wait_entry(facts)
            if "program" in (config.get("effective") or {}):
                del config["effective"]["program"]
            if diagnostic := dsh_journal_diagnostic(row["facts"]):
                facts["diagnostic"] = {**diagnostic, "origin": diagnostic["code"], "operation_id": ref.operation_id,
                                       "turn_id": ref.turn_id}
            elif conflict := progress.get("stage", {}).get("callback_conflict"):
                evidence = conflict if isinstance(conflict, dict) else {"code": "native_callback_conflict"}
                facts["diagnostic"] = {**evidence, "origin": evidence["code"], "operation_id": ref.operation_id,
                                       "turn_id": ref.turn_id}
            elif diagnostic := load_json(row["facts"]).get("diagnostic"):
                facts["diagnostic"] = diagnostic
            elif rejected_callback:
                facts["diagnostic"] = rejected_callback
            elif not terminal and (history := progress.get("stage", {}).get("native_history")):
                rpc = history.get("native_rpc_code")
                if rpc in (-32600, -32601, -32602):
                    reason = "native_session_recovery_unavailable"
                elif history.get("attempt", 0) >= 3:
                    reason = "native_session_recovery_retry_exhausted"
                else:
                    reason = "native_session_recovery_unverified"
                facts["diagnostic"] = {"code": reason, "native_rpc_code": rpc, "native_record_ref": {
                    key: history[key] for key in ("connection_id", "owner_epoch", "seq", "method", "sha256")
                    if key in history}}
                facts["business_outcome"] = "unknown"
            facts["configuration"] = config
            facts["attached"] = ref.turn_id is not None and (
                current is not None and (not observation_ended or ref.provider == "codex")
                or bool(terminal and not closed and row["is_current"] and self.transport is not None
                        and self.transport(ref, row["connection_id"], row["turn_epoch"]) is not None))
            if lease_live and current is None and not terminal:
                if load_json(row["head"]).get("recovering") == ref.operation_id:
                    facts["recovery"] = {"state": "in_progress", "reason": "recovery_in_progress",
                                         "owner_id": row["owner_id"]}
                elif self.live is not None:
                    facts.update(last_recorded_state=status, state="unknown",
                                 limitation="original_native_connection_unobservable")
            if row["release_basis"] == "not_sent":
                facts["acceptance"] = "prompt_not_sent"
                facts["observation_ended"] = True
                basis = load_json(row["facts"]).get("outcome_basis", {})
                facts["observation_end_basis"] = {
                    "source": "startup", "reason": basis.get("reason") or "prompt_not_sent",
                }
                if reason := basis.get("reason"):
                    diagnostic = {"code": reason, **basis.get("diagnostic", {}), **{
                        key: basis[key] for key in ("available_efforts", "available_efforts_reason") if key in basis
                    }}
                    if reason == "thread_archived_externally":
                        diagnostic["message"] = "Unarchive this thread in Codex App before retrying followup."
                    if ref.provider == "codex" and reason == "native_turn_unsettled":
                        diagnostic["message"] = (
                            "Codex requires verified idle before starting another turn. Use wait for the active turn "
                            "or cancel it when appropriate. Once the writer is idle, use a new request_key."
                        )
                    facts.setdefault("diagnostic", diagnostic)
            elif action == "unknown":
                facts["acceptance"] = "native_prompt_send_unknown"
        if not summary:
            facts["cancel_requested"] = bool(row["cancel_requested"])
            facts["native_stop_confirmed"] = terminal in ("cancelled", "canceled")
            facts["native_session_closed"] = row["close_phase"] == "confirmed"
            facts["stop_reason"] = None
        if terminal is not None:
            from chancery.hosts.render import terminal_diagnostic

            facts["terminal_basis"] = load_json(row["terminal_basis"])
            facts["stop_reason"] = terminal_stop_reason(facts["terminal_basis"])
            if diagnostic := terminal_diagnostic(facts["terminal_basis"]):
                facts.setdefault("diagnostic", diagnostic)
            if facts["terminal_basis"].get("source_ref", {}).get("cancel_signal"):
                facts["native_stop_confirmed"] = True
        if answer_pending:
            facts["answer_pending"] = True
        if row["close_phase"] is not None:
            facts["native_close"] = {"state": row["close_phase"]}
            facts["native_session_closed"] = row["close_phase"] == "confirmed"
        elif closed and ref.provider != "dsh":
            facts["native_close"] = "unconfirmed"
            facts["native_session_closed"] = False
            if ref.provider == "codex":
                from chancery.tasks.codex_hygiene import close_fields

                facts.update(close_fields(row))
        if observation_ended:
            facts["observation_ended"] = True
            facts["observation_end_basis"] = {"reason": progress.get("reason") or "observation_unavailable"}
        if writer_exit:
            facts.update(observation_ended=True, observation_end_basis=writer_exit, writer_exit_basis=writer_exit)
        if facts["in_flight"]:
            category = ("send_unconfirmed" if action == "unknown" else "observation_unknown" if observation_ended
                        else status if status.startswith("waiting_for") else "in_flight")
            reason = "native_prompt_send_unknown" if action == "unknown" else progress.get("reason") or status
            facts["attention"] = {"category": category, "reason": reason}
        if not summary:
            if terminal == "completed" and not answer_pending:
                from chancery.hosts.render import completion_fields

                facts.update(completion_fields(facts))
            if diagnostics := diagnostics_read_entry(facts):
                facts["diagnostics_read"] = diagnostics
                if observation_ended:
                    facts["hint"] = DIAGNOSTICS_READ_HINT
            elif any("request_read" in request for request in pending):
                if ref.provider == "codex":
                    from chancery.hosts.render import REQUEST_REPLY_HINT

                    facts["hint"] = REQUEST_REPLY_HINT
                else:
                    facts["hint"] = interaction_hint(next(request for request in pending if request.get("request_read")))
        if facts.get("pending_requests_limitation") == "native_projection_pending":
            facts.pop("hint", None)
        if summary:
            return {key: facts.get(key) for key in (
                "task_id", "operation_id", "turn_id", "provider", "label", "workspace", "caller_family",
                "created_at", "state", "duration_seconds", "answer_characters", "prompt_terminal", "final",
                "task_closed", "attention", "model", "reasoning_effort", "config_source",
                *(key for key in ("delegation", "escalate_to") if key in facts),
                *(("model_source", "reasoning_effort_source") if "model_source" in facts else ()),
            )}
        if self.access_check and (access := self.access_check(db, row, snapshots)):
            facts["native_access"] = access
        facts["revision"] = fingerprint(facts)
        return facts

    def status(self, task_id, *, ref=None, audit=None):
        with self.state.read() as db:
            row = select_operation(db, task_id, operation_id=ref.operation_id if ref else None,
                                   turn_id=ref.turn_id if ref else None, provider=ref.provider if ref else None)
            head = self.head(db, row)
        if hasattr(audit, "bind"):
            audit.bind(**identity(ref_for(row)))
        return head

    def page_tasks(self, provider=None, cursor=None, limit=20, *, scope="all", state_filter="all",
                   view="full", owner_key=None):
        from chancery.permissions.modeb import page_interaction_rows

        if (provider not in (None, *EXECUTOR_PROVIDERS) or type(limit) is not int or not 1 <= limit <= 100
                or scope not in ("all", "mine") or state_filter not in ("all", "active")
                or view not in ("full", "summary")):
            raise ToolError("invalid_params", "Invalid Mode B task page parameters")
        generation = self.state.generation
        stamp = [generation.format, generation.root_id, generation.install_epoch, provider, scope,
                 owner_key if scope == "mine" else None, state_filter]
        before = None
        if cursor is not None:
            try:
                fields = decode_cursor(cursor)
                if (not isinstance(fields, list) or fields[:-1] != stamp or encode_cursor(fields) != cursor
                        or type(fields[-1]) is not int or not 0 < fields[-1] < 2**63):
                    raise ValueError
                before = fields[-1]
            except (ValueError, TypeError, IndexError) as exc:
                raise ToolError("invalid_cursor", "Task cursor belongs to another filter, owner or generation") from exc
        terms, params = ["o.is_current=1"], []
        if provider is not None:
            terms.append("t.provider=?")
            params.append(provider)
        if scope == "mine":
            terms.append("""EXISTS (SELECT 1 FROM operation f JOIN capacity a ON a.op=f.id
                          WHERE f.task=t.id AND f.kind='dispatch' AND a.caller_key=?)""")
            params.append(owner_key)
        if state_filter == "active":
            terms.append("o.active=1")
        if before is not None:
            terms.append("t.id<?")
            params.append(before)
        with self.state.read() as db:
            rows = db.execute(_HEAD + " WHERE " + " AND ".join(terms) + " ORDER BY t.id DESC LIMIT ?",
                              (*params, limit+1)).fetchall()
            page = rows[:limit]
            requests = page_interaction_rows(db, [row["operation_id"] for row in page
                                                  if row["active"] and row["terminal_kind"] is None])
            snapshots = {"request_rows": requests}
            tasks = [self.head(db, row, summary=view == "summary", snapshots=snapshots) for row in page]
        cursor = encode_cursor([*stamp, rows[limit-1]["task_key"]]) if len(rows) > limit else None
        return {"tasks": tasks, "next_cursor": cursor, **({"scope": "mine"} if scope == "mine" else {})}

    def wait_snapshot(self, refs, pinned, *, clock, deadline, observed):
        buckets = {name: [] for name in ("completed", "in_flight", "needs_interaction", "unknown")}
        seen = set()
        with self.state.read() as db:
            for index, original in enumerate(refs):
                wanted = pinned.get(index, original)
                if clock() >= deadline:
                    missed = {**wanted, "reason": "deadline_before_read"}
                    if index in observed:
                        missed["last_observed_state"] = observed[index]
                    buckets["unknown"].append(missed)
                    continue
                try:
                    row = select_operation(db, **wanted)
                except ToolError as exc:
                    if len(refs) == 1 and exc.code == "binding_mismatch":
                        raise
                    buckets["unknown"].append({**wanted, "reason": exc.code})
                    continue
                actual = ref_for(row)
                pinned[index] = identity(actual)
                if actual in seen:
                    continue
                seen.add(actual)
                head = self.head(db, row)
                if (not head["prompt_terminal"] and not head["in_flight"] and head["state"] != "failed"
                        and not head.get("writer_exit_basis")):
                    head.update(state="unknown", pending_requests_limitation="original_native_connection_unobservable")
                    if actual.provider != "codex":
                        head.pop("pending_requests", None)
                    head.pop("revision")
                    head["revision"] = fingerprint(head)
                observed[index] = head["state"]
                if head["state"] == "unknown":
                    group = "unknown"
                elif wait_complete(head):
                    group = "completed"
                elif any(request["respondable"] for request in head["pending_requests"]):
                    group = "needs_interaction"
                else:
                    group = "in_flight"
                buckets[group].append(head)
        return buckets

    def _permission_result(self, db, row, ref, request_id, offset, limit, snapshot_sha256, audit):
        from chancery.tasks.reads import _page

        if not row["is_current"]:
            raise ToolError("binding_mismatch", "Permission must belong to the current turn", **identity(ref))
        if hasattr(audit, "bind"):
            audit.bind(**identity(ref), request_id=request_id)
        text, review, source, latest = read_permission(db, self.state.store, ref, request_id, snapshot_sha256)
        head = self.head(db, row)
        body = {**identity(ref), **delegation_fields(row), "request_id": request_id, "source": "permission_operation_details",
                **{key: head[key] for key in ("acceptance", "write_status", "native_prompt_send_unknown")},
                **({"recovery": head["recovery"]} if head.get("recovery") else {}),
                "binding": source["binding"], "details_status": "verified",
                "review_sha256": review.review_sha, "source_snapshot_sha256": review.source_sha,
                "snapshot_native_frontier": review.latest_frontier, "latest_native_frontier": latest,
                "updates_after_snapshot": latest > review.latest_frontier}
        if offset is None:
            return {**body, "readable_detail": True, "snapshot_ref": source}
        return {**body, **_page(text[offset:offset+limit], offset, review.source_sha, len(text), snapshot_sha256)}

    def result(self, task_id, section="answer", turn_id=None, request_id=None, offset=None, limit=12000,
               snapshot_sha256=None, *, view="full", transcript_view="summary", source_ref=None, audit=None):
        from chancery.tasks.reads import _configuration_summary, _configuration_summary_page, _json_page

        if (type(limit) is not int or not 1 <= limit <= 16_000
                or offset is not None and (type(offset) is not int or offset < 0)):
            raise ToolError("invalid_params", "Invalid result page offset or limit")
        if (transcript_view not in ("summary", "native") or section != "transcript"
                and (transcript_view != "summary" or source_ref is not None)
                or source_ref is not None and transcript_view != "native"):
            raise ToolError("invalid_params", "Native source selection requires a native transcript")
        with self.state.read() as db:
            row = select_operation(db, task_id, turn_id=turn_id)
            ref = ref_for(row)
            if request_id is not None:
                return self._permission_result(db, row, ref, request_id, offset, limit, snapshot_sha256, audit)
            offset = offset or 0
            if (offset and section in ("answer", "configuration", "turns", "usage", "diagnostics", "transcript")
                    or transcript_view == "native") and turn_id is None:
                raise ToolError("invalid_params", "This result requires its original turn_id", field="turn_id")
            if hasattr(audit, "bind"):
                audit.bind(**identity(ref))
            if section == "configuration" and view == "summary":
                config = read_turn_config(row["config"], row["selection"], ref.operation_id, row["connection_id"])
                if "requested" not in config:
                    config["requested"] = load_json(row["selection"]).get("settings", {})
                summary = _configuration_summary(config, ref.provider)
                path = model_catalog_path(self.state.root)
                summary.update(_configuration_gate(row, config["requested"], config, override_path=path))
                subject = operation_subject(row, config, override_path=path)
                return {**identity(ref), **delegation_fields(row), "source": section,
                        **_configuration_summary_page(summary, subject, offset, limit, snapshot_sha256)}
            head = self.head(db, row)
            body = {**identity(ref), **delegation_fields(row), "source": section,
                    "state": head["state"], "final": head["final"],
                    "answer_attribution": head["answer_attribution"], "business_outcome": head["business_outcome"],
                    "task_closed": head["task_closed"], "prompt_terminal": head["prompt_terminal"],
                    "terminal_kind": head["terminal_kind"], "stop_reason": head.get("stop_reason"),
                    **{key: head[key] for key in ("acceptance", "write_status", "native_prompt_send_unknown")}}
            if section == "resource" and "terminal_basis" in head:
                body["terminal_basis"] = head["terminal_basis"]
            if "writer_exit_basis" in head:
                body["writer_exit_basis"] = head["writer_exit_basis"]
            if "native_access" in head:
                body["native_access"] = head["native_access"]
            if "native_selection_mismatch" in head:
                body["native_selection_mismatch"] = head["native_selection_mismatch"]
            if diagnostic := dsh_journal_diagnostic(row["facts"]):
                body["diagnostic"] = diagnostic
            if section == "answer":
                if self.live is not None and row["active"] and ref.provider != "codex" and not head["prompt_terminal"]:
                    current = self.live(ref)
                    if current and current["epoch"] == row["owner_epoch"] and current.get("partial_answer"):
                        from chancery.tasks.reads import _page, digest

                        text = current["partial_answer"]
                        return {**body, "final": False, "reason": "in_progress",
                                **_page(text[offset:offset+limit], offset, digest(text), len(text), snapshot_sha256)}
                try:
                    page = read_answer_page(db, ref, offset, limit, snapshot_sha256)
                except ModeBError as exc:
                    raise tool_error(exc) from exc
                return {**body, **{key: getattr(page, key) for key in _PAGE_FIELDS},
                        "final": page.final, "reason": page.reason}
            if section == "transcript":
                return {**body, **self._transcript(db, ref, row["workspace"], transcript_view, source_ref,
                                                   offset, limit, snapshot_sha256)}
            if section == "usage":
                value = usage_readback(db, row, root=self.state.root, configuration=head["configuration"],
                                       attribution=head["answer_attribution"], business_outcome=head["business_outcome"])
            elif section == "configuration":
                value = {**head["configuration"], **configuration_binding(row)}
                body["subject"] = operation_subject(row, value, override_path=model_catalog_path(self.state.root))
            elif section in ("resource", "stderr"):
                value = self._resource(db, row, ref, section)
            elif section == "actions":
                value = []
                for saved in db.execute("""
                    SELECT a.action_id,a.kind,a.phase,a.attempt,
                           CASE WHEN a.kind IN ('close','reply','steer') THEN a.receipt END AS receipt,
                           CASE WHEN a.kind='steer' THEN a.intent END AS intent
                    FROM action a JOIN operation o ON o.id=a.op
                    WHERE o.operation_id=? ORDER BY a.id
                """, (ref.operation_id,)):
                    action = dict(saved)
                    action.pop("intent")
                    if saved["kind"] == "steer":
                        action.update(steer_status(saved))
                    if receipt := action.pop("receipt"):
                        attempts = action_attempts(receipt)
                        if attempts and attempts[-1].get("basis") in (
                            "native_rpc_error", "native_rpc_timeout", "native_connection_lost", "session_close_response",
                            "native_close_unconfirmed", "native_tool_completed",
                        ):
                            action["native_receipt"] = {key: attempts[-1][key] for key in (
                                "basis", "native_id", "source_sha256", "raw_error", "session_cleanup",
                            ) if key in attempts[-1]}
                    value.append(action)
            elif section == "turns":
                value = [{"task_id": ref.task_id, "operation_id": entry["operation_id"], "turn_id": entry["turn_id"],
                          "connection_id": entry["connection_id"],
                          "native_session_id": load_json(entry["native_scope"])[2] if entry["native_scope"] else None,
                          "thread_id": load_json(entry["native_scope"])[2]
                          if ref.provider == "codex" and entry["native_scope"] else None,
                          "native_turn_id": load_json(entry["native_turn"]) if entry["native_turn"] else None,
                          "prompt_rpc_id": (load_json(entry["binding"]) or {}).get("prompt_rpc_id")
                          if entry["binding"] else None,
                          "answer_attribution": load_json(entry["attribution"] or "{}"),
                          "terminal_kind": entry["terminal_kind"], "current": bool(entry["is_current"]),
                          **({"diagnostic": proof} if (proof := dsh_journal_diagnostic(entry["facts"])) else {})}
                         for entry in db.execute("""
                    SELECT o.operation_id,b.turn_id,b.terminal_kind,b.native_turn,b.binding,b.native_scope,b.attribution,
                           b.connection_id,o.is_current,o.facts FROM task t
                    JOIN operation o ON o.task=t.id AND o.provider=t.provider LEFT JOIN turn b ON b.op=o.id
                    WHERE t.task_id=? ORDER BY o.id
                """, (ref.task_id,))]
            elif section in ("projection", "observation", "diagnostics"):
                value = head if section == "projection" else {key: head[key] for key in (
                    "progress", "terminal_basis", "observation_end_basis", "native_close", "diagnostic",
                ) if key in head}
                if section == "observation":
                    value["interactions"] = interaction_heads(db, ref, reply_available=False)
            else:
                raise ToolError("invalid_params", "Unknown Mode B result section", field="section")
            return {**body, **_json_page(value, offset, limit, snapshot_sha256)}

    def _resource(self, db, row, ref, section):
        epoch = row["turn_epoch"] if ref.turn_id else row["owner_epoch"]
        transport = (self.transport(ref, row["connection_id"], epoch)
                     if self.transport is not None and row["is_current"] else None)
        proof = load_json(row["facts"]).get("retirement")
        if section == "stderr":
            if transport is None:
                saved = (load_json(row["head"]).get("stderr") if ref.turn_id is None and ref.provider == "agy"
                         else (proof or {}).get("stderr"))
                if saved:
                    counters = {key: saved[key] for key in (
                        "eof", "max_bytes", "bytes_received", "bytes_dropped", "tail_start_byte") if key in saved}
                    return {**counters, "tail": "", "observation": "retained"}
                return {"tail": "", "observation": "unknown"}
            tail = transport.stderr_snapshot(include_tail=ref.provider not in ("codex", "agy"))
            tail.pop("bytes_retained", None)
            return {**tail, "observation": "live"}
        binding = read_turn_binding(row) if ref.turn_id is not None else None
        fields = transport.resource_snapshot() if transport is not None else {}
        if proof:
            fields.update(retirement=proof)
        if ref.provider == "codex" and (observation := read_meta(db, "collector", f"native-observation/{ref.operation_id}")):
            fields["observation_slot_diagnostic"] = observation
        config = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
        if ref.provider == "codex" and binding is not None:
            # Use the creation receipt even when reading a later resumed turn.
            created = db.execute("""
                SELECT json_extract(b.config,'$.native.thread_creation') FROM turn b
                JOIN operation o ON o.id=b.op WHERE o.task=? AND b.native_scope=?
                ORDER BY b.prompt_seq LIMIT 1
            """, (row["task_key"], row["session_scope"])).fetchone()
            if created and created[0]:
                original = load_json(created[0])
                fields.update(native_thread_source=original.get("source"), thread_creation_program=original["program"])
        program = turn_program(row, config) if binding is not None else {}
        return {**fields, "attached": bool(fields.get("transport_open")),
                "native_session_id": binding["session_id"] if binding is not None else None,
                "attachment": {"connection_id": row["connection_id"], "owner_epoch": row["turn_epoch"],
                               "native_session_id": binding["session_id"], "home_ref": binding["home"]}
                if binding is not None else None,
                **({"program": {key: program[key] for key in ("path", "mode", "version") if key in program}}
                   if program else {})}

    def _transcript(self, db, ref, workspace, view, requested, offset, limit, want_sha):
        from chancery.tasks.reads import _json_page

        if ref.turn_id is None:
            raise ToolError("turn_not_found", "Select a bound original turn", task_id=ref.task_id)
        row = turn_record(db, ref)
        summary = SummaryTranscript(ref.turn_id, read_turn_transcript(row)).snapshot()
        refs = summary["source_refs"]
        metadata = {"transcript_view": view, "through_seq": summary["through_seq"]}
        if view == "summary":
            # Compact summaries omit the version of the original attribution.
            # Use the same bound turn receipt as status, turns and answer pages.
            if summary["answer_attribution"]:
                summary["answer_attribution"] = load_json(row["attribution"])
            if not refs:
                metadata.update(source_status="unavailable", source_reason="no_native_source")
            else:
                metadata["source_status"] = "partial" if summary["omitted"]["source_refs"] else "unchecked"
            return {**metadata, **_json_page(summary, offset, limit, want_sha)}
        try:
            if not refs:
                raise SourceUnavailable("no_native_source")
            if not isinstance(requested, dict) or requested not in refs:
                raise SourceUnavailable("binding_mismatch")
            source = SourceRef(**requested)
            binding = read_turn_binding(row)
            if self.register_source_root is not None:
                self.register_source_root(ref.provider, workspace, binding["home"])
            prompt_sha = None
            if source.encoding in ("kimi-wire", "dsh-v4"):
                sent = db.execute("""
                    SELECT a.intent FROM operation o JOIN action a ON a.op=o.id AND a.scope_key='prompt:'||o.id
                    WHERE o.operation_id=? AND a.phase IN ('sent','confirmed')
                """, (ref.operation_id,)).fetchone()
                prompt_sha = sent_prompt_sha(sent["intent"]) if sent else None
            native = self.sources.read(source, ref, binding,
                                       load_json(row["native_turn"]) if row["native_turn"] is not None else None,
                                       prompt_sha256=prompt_sha)
        except (SourceUnavailable, TypeError, ValueError) as exc:
            reason = exc.reason if isinstance(exc, SourceUnavailable) else "binding_mismatch"
            raise ToolError("source_unavailable", "The original native range could not be verified",
                            **identity(ref), reason=reason, source_ref=requested,
                            summary={"task_id": ref.task_id, "turn_id": ref.turn_id,
                                     "section": "transcript", "transcript_view": "summary"}) from exc
        return {**metadata, "source_status": "verified", "range_sha256": source.range_sha256,
                **_json_page(native, offset, limit, want_sha)}


class TurnProjection:
    """One serial receive executor owns a turn. Published live heads are immutable."""

    def __init__(self, state, ref, native, *, clock=time.monotonic, changed=None, samples=None):
        self.state, self.ref, self.native = state, ref, native
        self.clock, self.changed = clock, changed
        self.samples = samples
        self.usage_stream = usage_stream(ref.provider, native.home, native.session_id)
        with state.read() as db:
            row = turn_record(db, ref)
        self.summary = SummaryTranscript(ref.turn_id, read_turn_transcript(row))
        configuration = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
        self.model = turn_model(configuration).get("value")
        self.durable = row["last_seq"]
        self.progress = {key: value for key, value in load_json(row["progress"]).items()
                         if key not in ("source", "last_durable_seq", "observed_us")}
        self.progress.setdefault("phase", "running")
        self._progress_lock = Lock()
        self._visible = None
        self._last_preview = float("-inf")
        self._signature = None
        self._seq_by_kind = {}
        self._usage = {}
        self._seen = set()
        self._seen_order = []
        self._running_tools = set(self.progress.get("activity", {}).get("running_tools", ()))
        self._last_activity_attempt = float("-inf")
        self._attempted_activity_phase = None

    def live(self):
        with self._progress_lock:
            return self._visible

    def publish_live(self):
        now = self.clock()
        if now - self._last_preview < 30:
            return
        signature = fingerprint(self.progress)
        if signature == self._signature or self.summary.through_seq <= self.durable:
            return
        preview = {**deepcopy(self.progress), "observed_us": time.time_ns() // 1000}
        with self._progress_lock:
            self._last_preview, self._signature = now, signature
            self._visible = {"epoch": self.native.owner_epoch, "progress": preview,
                             "through_seq": self.summary.through_seq}
        if self.changed is not None:
            self.changed()

    def receive(self, seq, event=None, *, publish=True, activity=None, checkpoint_activity=True):
        self.summary.advance(seq)
        if event is None:
            if activity is not None:
                self._observe_activity(seq, activity, checkpoint=checkpoint_activity)
                if publish:
                    self.publish_live()
            return False
        key = (seq, event["kind"])
        if key in self._seen or seq <= self.durable and event["kind"] not in ("permission",):
            return False
        self._seen.add(key)
        self._seen_order.append(key)
        if len(self._seen_order) > 512:
            self._seen.remove(self._seen_order.pop(0))
        self.summary.add(seq, event)
        field = {"tool": "last_tool", "plan": "plan", "message": "preview"}.get(event["kind"])
        if field and seq >= self._seq_by_kind.get(field, 0):
            self._seq_by_kind[field] = seq
            if field == "preview":
                candidate = next((entry.get("excerpt") for entry in reversed(self.summary.entries)
                                  if entry["kind"] == "message"), None)
            elif field == "plan":
                candidate = event["steps"]
            else:
                candidate = {key: event[key] for key in ("tool_id", "title", "state")}
            self.progress[field] = candidate
        if activity is not None:
            self._observe_activity(seq, activity, event, checkpoint=checkpoint_activity)
        if publish:
            self.publish_live()
        return True

    def _observe_activity(self, seq, phase, event=None, *, checkpoint):
        """Keep a durable clock for native activity without saving thought content."""
        previous = self.progress.get("activity", {})
        if seq <= previous.get("seq", 0):
            return
        if event is not None and event["kind"] == "tool":
            tool = event["tool_id"]
            if event["state"] in ("completed", "failed", "declined"):
                self._running_tools.discard(tool)
            elif event["state"] == "in_progress" and len(self._running_tools) < 64:
                self._running_tools.add(tool)
        if self._running_tools:
            phase = "tool"
        evidence = {"phase": phase, "seq": seq, "observed_us": time.time_ns() // 1000,
                    "running_tools": sorted(self._running_tools)}
        self.progress["activity"] = evidence
        if not checkpoint:
            return
        sampled = self.clock()
        if phase == self._attempted_activity_phase and sampled - self._last_activity_attempt < 30:
            return
        self._attempted_activity_phase = phase
        self._last_activity_attempt = sampled
        try:
            with self.state.write(task=self.ref, epoch=self.native.owner_epoch, timeout=.025) as tx:
                tx.record_turn_activity(self.ref, self.native, evidence, last_tool=self.progress.get("last_tool"))
        except (ModeBError, sqlite3.OperationalError) as exc:
            if not (exc.code == "busy" if isinstance(exc, ModeBError) else write_busy(exc)):
                raise

    def observe_usage(self, unit):
        if unit.ref != self.ref:
            raise ValueError("Usage does not belong to the original turn")
        # Replace a unit's uncommitted snapshot. Contradictory evidence is
        # handed to the ledger in order, even if it arrives before the barrier.
        key = unit.stream, unit.unit_key
        previous = self._usage.get(key)
        if previous is None:
            self._usage[key] = [unit]
        else:
            last = previous[-1]
            if (last.counts == unit.counts and last.source_kind == unit.source_kind
                    and last.state == unit.state and last.basis == unit.basis):
                return
            if len(previous) == 1 and last.source_kind == unit.source_kind and all(
                unit.counts.get(name, -1) >= count for name, count in last.counts.items()
            ):
                previous[0] = unit
            else:
                previous.append(unit)
        if sum(map(len, self._usage.values())) > 128:
            raise ModeBError("backpressure", "Too many unsettled native usage observations")

    def barrier(self, *, phase=None, reason=None, terminal=None, outcome=None, answer=None,
                final=False, answer_reason=None, command=None, config=None, expected_revision=None,
                answer_start_seq=None, defer_completion=False, task_scope=False):
        prepared = prepare_answer(answer) if answer is not None else None
        # Clone the bounded in-memory view so a failed transaction cannot
        # expose a review SHA or answer reference that was rolled back.
        saved = self.summary.snapshot()
        summary = SummaryTranscript(self.ref.turn_id, saved)
        progress = dict(self.progress)
        if self.samples is not None and (sampled := self.samples()):
            progress["stage"] = {**progress.get("stage", {}), "slow_native": sampled}
        if phase is not None:
            progress["phase"] = phase
        if reason is not None:
            progress["reason"] = reason
        elif phase in _TERMINAL_PROGRESS or phase == "running":
            progress.pop("reason", None)
        if final and answer_start_seq is not None:
            progress.pop("preview", None)
        through = summary.through_seq
        progress["observed_us"] = time.time_ns() // 1000

        deadline = time.monotonic() + 5
        while True:
            try:
                with self.state.write(expected_generation=self.state.generation,
                                      task=self.ref.task_id if task_scope else self.ref,
                                      expected_revision=expected_revision) as tx:
                    if terminal is not None:
                        tx.record_terminal(self.ref, terminal, outcome=outcome, defer_completion=defer_completion)
                        if self.ref.provider == "dsh":
                            queue_dsh_usage(tx, self.ref, self.usage_stream, time.time_ns() // 1000)
                        elif not self._usage and not tx.has_turn_usage(self.ref):
                            # Kimi settles via the bound wire journal, including failed prompts.
                            if outcome == "failed" and self.ref.provider != "kimi":
                                tx.apply_usage(pending_usage(self.ref, self.usage_stream, state="unknown",
                                                             reason="native_usage_unavailable"))
                            else:
                                next_due = time.time_ns() // 1000 if self.ref.provider == "kimi" else None
                                tx.apply_usage(pending_usage(self.ref, self.usage_stream, next_due_us=next_due))
                    elif outcome is not None:
                        tx.record_outcome(self.ref, outcome, {"source": "observation", "reason": reason})
                    if prepared is not None and tx.publish_answer(
                        self.ref, prepared, final=final, reason=answer_reason,
                    ):
                        answer_ref = {"operation_id": self.ref.operation_id, "turn_id": self.ref.turn_id,
                                      "sha256": prepared.sha256}
                        attribution = load_json(tx._resolve(self.ref, turn=True)["attribution"])
                        summary.set_answer(max(1, through), answer_ref, attribution,
                                           start_seq=answer_start_seq)
                    for units in self._usage.values():
                        for unit in units:
                            tx.apply_usage(unit)
                    result = command(tx, summary) if command is not None else None
                    through = summary.through_seq
                    tx.record_turn_summary(self.ref, self.native, through_seq=through, transcript=summary.snapshot(),
                                           progress=progress, config=config)
                break
            except (sqlite3.OperationalError, ModeBError) as exc:
                if not (write_busy(exc) or isinstance(exc, ModeBError) and exc.code == "busy"):
                    raise
                if time.monotonic() >= deadline:
                    with self._progress_lock:
                        self._visible = {"epoch": self.native.owner_epoch, "through_seq": through,
                                         "progress": {"phase": "degraded", "reason": "storage_busy"}}
                    if self.changed is not None:
                        self.changed()
                    raise
                time.sleep(0.025)
                summary = SummaryTranscript(self.ref.turn_id, saved)
        self.summary, self.durable = summary, through
        self.progress = {key: value for key, value in progress.items() if key != "observed_us"}
        self._usage.clear()
        with self._progress_lock:
            self._visible = None
        return result
