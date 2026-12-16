"""Read the small metadata projections used by offline review."""

from pathlib import Path
import sqlite3

from chancery.api.schema import TOOL_SCHEMAS
from chancery.common import dumps
from chancery.state import StateError
from chancery.state.classify import classify_snapshot
from chancery.state.modeb_projection import _timestamp
from chancery.state.modeb_schema import load_json
from chancery.state.modeb_store import read_turn_config
from chancery.state.readonly import read_snapshot
from .issues import FAMILIES, REF_IDS, parse_timestamp, safe_identifier


class ReviewError(RuntimeError):
    pass


_SNAPSHOT_ERROR = ("Could not obtain a consistent read-only state snapshot. Check --state-dir and retry once "
                   "state maintenance or the active writer has finished.")
_INTERACTION_KINDS = {"session/request_permission": "permission", "elicitation/create": "question"}
_REPLY_SUCCESS_STATES = {"reply_written", "confirmed", "answered"}


def snapshot(state_dir, read):
    try:
        root = Path(state_dir).expanduser().absolute()
        return read_snapshot(root, lambda db: read(Evidence(db)))
    except FileNotFoundError as exc:
        raise ReviewError("No state database found under --state-dir (expected store/state.sqlite3).") from exc
    except ReviewError:
        raise
    except (OSError, sqlite3.Error, StateError, ValueError) as exc:
        raise ReviewError(_SNAPSHOT_ERROR) from exc


def operation_key(row):
    return row.get("provider"), row.get("task_id"), row.get("operation_id")


def task_key(row):
    return row.get("provider"), row.get("task_id")


def _stamp(value):
    # Migrated records may use 0 for source timestamps that were absent.
    if type(value) is int and value > 0:
        try:
            return _timestamp(value)
        except (ValueError, OSError, OverflowError):
            pass
    return None


def _ns_stamp(value):
    return _stamp(value // 1000) if type(value) is int else None


_MODEB_SCOPE = """
    JOIN operation o ON o.id={source}.op JOIN task t ON t.id=o.task LEFT JOIN turn b ON b.op=o.id
"""


class Evidence:
    def __init__(self, db):
        try:
            identity = classify_snapshot(db)
        except StateError as exc:
            raise ReviewError(str(exc)) from exc
        self.db = db
        self.root_id = identity["state_root_id"]

    def ref(self, row, observed_at):
        ids = {key: row[key] for key in REF_IDS[1:] if safe_identifier(row.get(key))}
        if not ids:
            return {}
        ref = {"state_root_id": self.root_id, **ids} if self.root_id else ids
        for field in ("caller_family", "provider"):
            if row.get(field) in FAMILIES:
                ref[field] = row[field]
        if (stamp := parse_timestamp(observed_at)) is not None:
            ref["observed_at"] = stamp.isoformat().replace("+00:00", "Z")
        return ref

    def tasks(self):
        for row in self.db.execute("""
            SELECT t.task_id,t.provider,t.created_us,t.id AS seq,t.workspace,t.project_key,
                   o.operation_id AS current_operation_id
            FROM task t LEFT JOIN operation o ON o.task=t.id AND o.is_current=1
        """):
            yield dict(row) | {"created_at": _stamp(row["created_us"])}

    def calls(self):
        for row in self.db.execute("""
            SELECT c.invocation_id,c.published_seq,c.connection_id,c.tool,c.class,c.failure_ns,
                   coalesce(o.provider,c.provider) AS provider,t.task_id,o.operation_id,b.turn_id,
                   c.identity_json,c.timing_json,c.output_json
            FROM call_audit c LEFT JOIN operation o ON o.id=c.op LEFT JOIN task t ON t.id=o.task
            LEFT JOIN turn b ON b.op=o.id
        """):
            identity, timing, output = (load_json(row[key]) for key in ("identity_json", "timing_json", "output_json"))
            stage, code = output.get("stage"), output.get("code")
            catalog = stage == "catalog_probe"
            tool = row["tool"]
            standalone_catalog = tool == "agent_catalog_probe" and catalog
            if tool not in TOOL_SCHEMAS and not standalone_catalog:
                continue
            lineage = identity.get("lineage") or {}
            result = {key: row[key] for key in ("invocation_id", "published_seq", "connection_id", "provider")}
            result["tool"] = "info" if standalone_catalog else tool
            for key in ("task_id", "operation_id", "turn_id"):
                result[key] = row[key] or lineage.get(key) or identity.get(key)
            received = (output.get("received_at") or _ns_stamp(timing.get("received_ns"))
                        or _ns_stamp(row["failure_ns"]) or _ns_stamp(timing.get("done_ns")))
            if row["published_seq"] is None and received is None and row["class"] != "failure":
                # Native actions can reserve an audit identity without an MCP call.
                continue
            error = output.get("is_error") is True
            audit_errors = output.get("audit_errors")
            if (not audit_errors and row["class"] == "failure" and code
                    and (output.get("reason") or stage != "tool" or not error)):
                audit_errors = [{"stage": stage, "code": code}]
            duration = timing.get("total_ms")
            elapsed = timing.get("elapsed_us")
            if duration is None and type(elapsed) is int and elapsed >= 0:
                duration = elapsed / 1000
            result.update(
                received_at=received, stamp=parse_timestamp(received),
                workspace=identity.get("workspace"),
                caller_family=identity.get("caller_family") or output.get("caller_family") or identity.get("host"),
                is_error=error, error_code=(output.get("error") or {}).get("code") or (code if error else None),
                audit_errors=dumps(audit_errors) if audit_errors else None, total_ms=duration,
                frame_bytes=output.get("frame_bytes"), poll_ms=timing.get("poll_ms"),
                slow_stacks=dumps(timing["slow_stacks"]) if timing.get("slow_stacks") is not None else None,
                directory_timeout=output.get("directory_timeout", timing.get("directory_timeout")),
                catalog_status=output.get("catalog_status") or (code if catalog else None),
                catalog_reason=output.get("catalog_reason") or ((output.get("reason") or code) if catalog else None),
                catalog_probed=output.get("catalog_probed", True if catalog else None),
                diagnostic_code=(output.get("diagnostic") or {}).get("code"),
                replayed=output.get("replayed"), section=output.get("section"), refresh=output.get("refresh"),
            )
            yield result

    def operations(self, tasks):
        operations = {}
        for row in self.db.execute("""
            SELECT t.provider,t.task_id,t.head,o.operation_id,o.kind,o.accepted_us,o.business,o.selection,o.facts,
                   b.turn_id,b.connection_id,b.terminal_kind,b.terminal_us,b.terminal_basis,b.config,b.progress,
                   c.state,c.started_us,c.released_us,c.basis,c.proof,c.granularity,c.pause,c.resume_reason,
                   a.phase AS close_phase,a.receipt AS close_receipt,x.operation_id AS close_operation
            FROM operation o JOIN task t ON t.id=o.task LEFT JOIN turn b ON b.op=o.id
            LEFT JOIN capacity c ON c.op=o.id
            LEFT JOIN action a ON a.id=(SELECT max(id) FROM action WHERE task=t.id AND kind='close')
            LEFT JOIN operation x ON x.id=a.op
        """):
            if (row["provider"], row["task_id"]) not in tasks:
                continue
            facts, selection = load_json(row["facts"]), load_json(row["selection"])
            # Migration stored these original facts inside Mode B operation records.
            legacy = facts.get("legacy_outcome") or {}
            terminal = load_json(row["terminal_basis"] or "{}")
            progress = load_json(row["progress"] or "{}")
            closed = (facts.get("legacy_close") or [{}])[0]
            if row["close_phase"] is not None and not closed:
                phase = row["close_phase"]
                closed = {"operation_id": row["close_operation"],
                          "native_state": ("closed" if phase == "confirmed" else
                                           "pending" if phase in ("intent", "attempting") else "unconfirmed"),
                          "requested_at": _stamp(_last_attempt(
                              load_json(row["close_receipt"]) if row["close_receipt"] else {}).get("recorded_us"))}
            if not closed and load_json(row["head"]).get("closed"):
                closed = {"native_state": "unconfirmed"}
            observed_end = legacy.get("observation_end_basis") or {}
            ended_at = (observed_end.get("local_end") or {}).get("recorded_at")
            observation_ended = progress.get("phase") in ("interrupted", "degraded") and row["terminal_kind"] is None
            if observation_ended and ended_at is None:
                ended_at = _stamp(progress.get("observed_us"))
            effective = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
            effective = effective.get("effective") or {}
            operation = {key: row[key] for key in ("provider", "task_id", "operation_id", "kind", "turn_id",
                                                  "connection_id", "terminal_kind")}
            proof = load_json(row["proof"] or "{}")
            writer_exit = proof.get("writer_exit_basis") if isinstance(proof.get("writer_exit_basis"), dict) else {}
            release_reason = (
                proof.get("reason")
                or writer_exit.get("reason")
                or (row["resume_reason"] if row["resume_reason"] == "original_native_process_exited" else None)
                or (terminal.get("reason") if terminal.get("reason") == "original_native_process_exited" else None)
            )
            operation.update(
                accepted_at=_stamp(row["accepted_us"]), terminal_at=_stamp(row["terminal_us"]),
                stop_reason=terminal.get("native_state") or terminal.get("reason") or legacy.get("stop_reason"),
                outcome_state="observation_ended" if observation_ended else legacy.get("state") or row["business"],
                observation_ended_at=ended_at, native_closed=legacy.get("native_session_closed"),
                caller_family=selection.get("caller_family"), route_id=selection.get("route_id"),
                capacity={"state": row["state"], "started_at": _stamp(row["started_us"]),
                          "released_at": _stamp(row["released_us"]), "release_basis": row["basis"],
                          "release_reason": release_reason,
                          "caller_granularity": row["granularity"], "resume_reason": row["resume_reason"],
                          "pause_kind": load_json(row["pause"] or "{}").get("kind")},
                close=closed,
            )
            for short, field in (("model", "model"), ("effort", "reasoning_effort"), ("tier", "service_tier")):
                for source, fields in (("effective", effective.get("fields", effective)),
                                       ("confirmed", facts.get("confirmed") or {})):
                    if isinstance(fact := fields.get(field), dict):
                        operation[f"{source}_{short}"] = dumps(fact)
            operations[operation_key(operation)] = operation
        return operations

    def actions(self):
        for row in self.db.execute(f"""
            SELECT t.provider,t.task_id,o.operation_id,b.turn_id,i.request_id,a.kind,a.phase,a.receipt,
                   json_extract(a.intent,'$.legacy_reply_scope_mismatch') AS scope_mismatch,
                   json_extract(c.timing_json,'$.received_ns') AS received_ns,
                   json_extract(c.output_json,'$.received_at') AS audit_received_at
            FROM action a {_MODEB_SCOPE.format(source="a")}
            LEFT JOIN interaction i ON i.id=a.interaction AND i.op=a.op AND i.part='request'
            LEFT JOIN call_audit c ON c.invocation_id=coalesce(json_extract(a.intent,'$.invocation_id'),
                                                              json_extract(a.intent,'$.legacy.invocation_id'))
            WHERE a.kind IN ('cancel','reply') ORDER BY a.id
        """):
            attempt = _last_attempt(load_json(row["receipt"]) if row["receipt"] else {})
            timestamp = _attempt_time(attempt)
            written = not row["scope_mismatch"] and row["phase"] in ("sent", "confirmed") and _attempt_written(attempt)
            yield dict(row) | {"created_at": _ns_stamp(row["received_ns"]) or row["audit_received_at"] or timestamp,
                               "write_status": "written" if written else None,
                               "answered_at": timestamp if written else None}

    def observation_ends(self):
        for row in self.db.execute(f"""
            SELECT t.provider,t.task_id,o.operation_id,e.recorded_us
            FROM delivery e {_MODEB_SCOPE.format(source="e")}
            WHERE e.state='event' AND e.event_key='observation_ended'
        """):
            yield dict(row) | {"recorded_at": _stamp(row["recorded_us"])}

    def interactions(self, operations, replies):
        for row in self.db.execute(f"""
            SELECT t.provider,t.task_id,o.operation_id,b.turn_id,i.request_id,i.conn AS connection_id,
                   i.state,i.method,i.binding,e.created_us
            FROM interaction i {_MODEB_SCOPE.format(source="i")}
            LEFT JOIN (
                SELECT op,json_extract(facts,'$.request_id') AS request_id,min(recorded_us) AS created_us
                FROM delivery WHERE state='event' AND event_key='needs_interaction' GROUP BY op,request_id
            ) e ON e.op=i.op AND e.request_id=i.request_id
            WHERE i.part='request'
        """):
            operation = operations.get((row["task_id"], row["operation_id"]))
            if operation is None:
                continue
            binding = load_json(row["binding"])
            review = binding.get("legacy_review") or {}
            kind = binding.get("kind") or review.get("kind") or _INTERACTION_KINDS.get(row["method"])
            state = "pending" if row["state"] in ("open", "needs_interaction") else row["state"]
            created_at = (review.get("created_at") or _stamp(_source_stamp(binding)) or _stamp(row["created_us"]))
            reply = replies.get((*operation_key(operation), row["turn_id"], row["request_id"]), {})
            if reply.get("scope_mismatch") and state in _REPLY_SUCCESS_STATES:
                state = "ended"
            reply_written = reply.get("write_status") == "written"
            answered_at = (None if reply.get("scope_mismatch") else
                           review.get("answered_at") or (reply["answered_at"] if reply_written else None))
            yield dict(row) | {"kind": kind, "state": state, "blocking": binding.get("blocking", review.get("blocking")),
                               "caller_family": operation.get("caller_family"), "created_at": created_at,
                               "answered_at": answered_at, "reply_written": reply_written}

    def notification_rows(self, operations, origins):
        subs = {}
        for row in self.db.execute(f"""
            SELECT t.provider,t.task_id,o.operation_id,b.turn_id,s.ticket,s.state,s.origin AS invocation_id,
                   s.conn AS connection_id,s.host AS caller_family,s.channel,s.binding,s.schedule
            FROM subscription s {_MODEB_SCOPE.format(source="s")}
        """):
            if operation_key(dict(row)) not in operations:
                continue
            binding, schedule = load_json(row["binding"]), load_json(row["schedule"])
            origin = origins.get(row["invocation_id"], {})
            subs[row["ticket"]] = dict(row) | {
                "created_at": binding.get("created_at") or origin.get("received_at"),
                "bound_at": binding.get("bound_at") or _stamp(binding.get("bound_us")),
                "loss_at": (binding.get("watch_last_loss") or {}).get("detected_at"),
                "watch_loss_count": binding.get("watch_loss_count", schedule.get("watch_loss_count")),
            }
        deliveries = []
        for row in self.db.execute("""
            SELECT s.ticket,d.state,d.recorded_us,d.receipt,d.notification_id
            FROM delivery d JOIN subscription s ON s.id=d.sub AND s.op=d.op
        """):
            if (sub := subs.get(row["ticket"])) is None:
                continue
            receipt = load_json(row["receipt"] or "{}")
            deliveries.append({**sub, "state": row["state"], "notification_id": row["notification_id"],
                               "observed_at": (receipt.get("observed_at") or _stamp(receipt.get("recorded_us"))
                                               or _stamp(row["recorded_us"]))})
        return list(subs.values()), deliveries


def _last_attempt(receipt):
    # Legacy actions keep the current write receipt at the root and use
    # attempts for earlier tries. Native Mode B receipts keep it in attempts.
    if not isinstance(receipt, dict):
        return {}
    if "write_status" in receipt:
        return receipt
    attempt = (receipt.get("attempts") or [receipt])[-1]
    return attempt if isinstance(attempt, dict) else {}


def _attempt_written(attempt):
    status = attempt.get("write_status")
    return (status == "written" or attempt.get("native_confirmed") is True
            or status is None and bool(attempt.get("bytes_written")))


def _attempt_time(attempt):
    return _stamp(attempt.get("recorded_us")) or attempt.get("answered_at") or attempt.get("written_at")


def _source_stamp(binding):
    for field in ("native_record_ref", "source_ref"):
        if type((reference := binding.get(field))) is dict and type(reference.get("observed_us")) is int:
            return reference["observed_us"]
    return None
