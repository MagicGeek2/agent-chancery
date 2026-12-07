"""Read the small metadata projections used by offline review."""

from pathlib import Path
import sqlite3

from chancery.state import StateError
from chancery.state.readonly import read_snapshot
from .issues import FAMILIES, REF_IDS, parse_timestamp, safe_identifier


class ReviewError(RuntimeError):
    pass


_SNAPSHOT_ERROR = ("Could not obtain a consistent read-only state snapshot. Check --state-dir and retry once "
                   "state maintenance or the active writer has finished.")


def snapshot(state_dir, read):
    try:
        root = Path(state_dir).expanduser().absolute()
        return read_snapshot(root, lambda db: read(Evidence(db)))
    except FileNotFoundError as exc:
        raise ReviewError("No state database found under --state-dir (expected store/state.sqlite3).") from exc
    except (OSError, sqlite3.Error, StateError, ValueError) as exc:
        raise ReviewError(_SNAPSHOT_ERROR) from exc


def operation_key(row):
    return row.get("provider"), row.get("task_id"), row.get("operation_id")


def task_key(row):
    return row.get("provider"), row.get("task_id")


class Evidence:
    def __init__(self, db):
        self.db = db
        self.tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        if not self.tables & {"task", "codex_task", "call_audit"}:
            raise ReviewError("The database has no recognizable Chancery review tables.")
        self.layouts = {}
        current = next(self.rows("v025_settings", ("state_root_id",)), {})
        previous = next(self.rows("state_meta", ("root_id",)), {}) if not current.get("state_root_id") else {}
        root_id = current.get("state_root_id") or previous.get("root_id")
        self.root_id = root_id if safe_identifier(root_id) else None

    def columns(self, table):
        if table not in self.layouts:
            self.layouts[table] = {row[1] for row in self.db.execute(f'PRAGMA table_info("{table}")')}
        return self.layouts[table]

    def rows(self, table, fields, *, json_fields=None, json_types=(), match=None, workspace=None):
        if table not in self.tables:
            return
        columns = self.columns(table)
        projected = [f'"{name}"' if name in columns else f'NULL AS "{name}"' for name in fields]
        for name, (field, path) in (json_fields or {}).items():
            if field in columns:
                extract = "json_type" if name in json_types else "json_extract"
                projected.append(f'''CASE WHEN json_valid("{field}")
                                     THEN {extract}("{field}", '{path}') END AS "{name}"''')
            else:
                projected.append(f'NULL AS "{name}"')
        if (match and match.keys() - columns) or (workspace is not None and "workspace" not in columns):
            return
        conditions = [f'"{field}"=?' for field in (match or {})]
        params = list((match or {}).values())
        if workspace is not None:
            prefix = workspace.rstrip("/") + "/"
            conditions.append("(workspace=? OR substr(workspace,1,length(?))=?)")
            params.extend((workspace, prefix, prefix))
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        cursor = self.db.execute(f'SELECT {", ".join(projected)} FROM "{table}"{where}', params)
        yield from map(dict, cursor)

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

    def tasks(self, workspace):
        for table in ("task", "codex_task"):
            for row in self.rows(table, ("task_id", "provider", "created_at", "seq", "current_operation_id"),
                                 workspace=workspace):
                if table == "codex_task":
                    row["provider"] = "codex"
                yield row

    def calls(self):
        fields = ("invocation_id", "published_seq", "connection_id", "tool", "provider", "task_id", "operation_id",
                  "turn_id", "received_at", "caller_family", "error_code", "total_ms", "frame_bytes", "catalog_status")
        timing = {name: ("timing_json", "$." + name) for name in ("total_ms", "poll_ms", "slow_stacks", "directory_timeout")}
        output = {name: ("output_json", "$." + name) for name in
                  ("received_at", "caller_family", "is_error", "frame_bytes", "audit_errors", "catalog_status",
                   "catalog_reason", "directory_timeout", "replayed", "section", "refresh", "catalog_probed")}
        output.update(error_code=("output_json", "$.error.code"), diagnostic_code=("output_json", "$.diagnostic.code"))
        for row in self.rows("call_audit", fields, json_fields={
            **{name + "_timing": spec for name, spec in timing.items()},
            **{name + "_output": spec for name, spec in output.items()},
        }, json_types=("catalog_probed_output",)):
            for name in timing:
                value = row.pop(name + "_timing")
                if value is not None or name not in row:
                    row[name] = value
            for name in output:
                value = row.pop(name + "_output")
                if value is not None or name not in row:
                    row[name] = value
            row["catalog_probed"] = {"true": True, "false": False}.get(row["catalog_probed"])
            row["stamp"] = parse_timestamp(row["received_at"])
            yield row

    def _by_operation(self, table, fields, keys, **options):
        columns = ("provider", "task_id", "operation_id", *fields)
        return {operation_key(row): row for row in self.rows(table, columns, **options) if operation_key(row) in keys}

    def operations(self, tasks):
        operations, turns = {}, {}
        for provider, table, turn_table in ((None, "operation", "turn"), ("codex", "codex_operation", "codex_task_turn")):
            for row in self.rows(table, ("provider", "task_id", "operation_id", "kind", "accepted_at"), json_fields={
                "outcome_state": ("outcome_json", "$.state"),
                "observation_ended_at": ("outcome_json", "$.observation_end_basis.local_end.recorded_at"),
                "native_closed": ("outcome_json", "$.native_session_closed"),
            }):
                row["provider"] = provider or row["provider"]
                if task_key(row) in tasks:
                    operations[operation_key(row)] = row
            turn_fields = ("task_id", "operation_id", "turn_id", "connection_id", "terminal_kind", "terminal_at")
            for row in self.rows(turn_table, turn_fields, json_fields={"stop_reason": ("outcome_json", "$.stop_reason")}):
                turns[provider == "codex", row["task_id"], row["operation_id"]] = row
        routing = self._by_operation("v026_operation", ("caller_family", "route_id"), operations, json_fields={
            "confirmed_model": ("confirmed_json", "$.model"),
            "confirmed_effort": ("confirmed_json", "$.reasoning_effort"),
            "confirmed_tier": ("confirmed_json", "$.service_tier"),
        })
        settings = self._by_operation("v026_turn_configuration", ("turn_id",), operations, json_fields={
            "effective_model": ("effective_json", "$.fields.model"),
            "effective_effort": ("effective_json", "$.fields.reasoning_effort"),
            "effective_tier": ("effective_json", "$.fields.service_tier"),
        })
        capacity = self._by_operation("v026_capacity", ("state", "started_at", "released_at", "release_basis"), operations,
                                      json_fields={"release_reason": ("release_evidence_json", "$.reason")})
        scheduling = self._by_operation("v026_operation_scheduling",
                                        ("caller_granularity", "pause_kind", "resume_reason"), operations)
        terminal = self._by_operation("v026_native_terminal", ("kind", "observed_at", "turn_id"), operations,
                                      json_fields={"reason": ("evidence_json", "$.reason")})
        close = {task_key(row): row for row in self.rows("v026_task_close", ("provider", "task_id", "operation_id",
                                                                            "native_state", "requested_at"))}
        for key, operation in operations.items():
            turn = turns.get((key[0] == "codex", *key[1:]), {})
            saved_terminal = terminal.get(key, {})
            operation.update(routing.get(key, {}))
            operation.update(settings.get(key, {}))
            operation.update(turn)
            operation["turn_id"] = operation.get("turn_id") or saved_terminal.get("turn_id")
            operation["terminal_kind"] = operation.get("terminal_kind") or saved_terminal.get("kind")
            operation["terminal_at"] = operation.get("terminal_at") or saved_terminal.get("observed_at")
            operation["stop_reason"] = operation.get("stop_reason") or saved_terminal.get("reason")
            operation["capacity"] = capacity.get(key, {})
            if key in scheduling:
                operation["capacity"].update(scheduling[key])
            operation["close"] = close.get(task_key(operation), {})
        return operations

    def actions(self):
        columns = ("task_id", "operation_id", "turn_id", "request_id", "phase", "created_at")
        refs = {"write_status": ("receipt_json", "$.write_status"), "write_seq": ("receipt_json", "$.write_ref.seq"),
                "write_event": ("receipt_json", "$.write_receipt_ref.event_id")}
        for table, provider in (("action", None), ("codex_action", "codex")):
            for kind in ("cancel", "reply"):
                for row in self.rows(table, columns, json_fields=refs, match={"kind": kind}):
                    yield row | {"kind": kind, "provider": provider}

    def _event_time(self, row, seq, event_id):
        # Both joins are on event metadata. Codex payloads can contain v3 chunks.
        table, key, identity, column = (("codex_evidence", "event_id", event_id, "recorded_at")
                                        if row["provider"] == "codex" else ("native_event", "seq", seq, "time_utc"))
        if type(identity) is not int:
            return None
        match = {key: identity, **{field: row[field] for field in ("task_id", "operation_id", "turn_id")}}
        return next(self.rows(table, (column,), match=match), {}).get(column)

    def interactions(self, operations, replies):
        columns = ("task_id", "operation_id", "turn_id", "request_id", "connection_id", "state", "created_at", "answered_at")
        refs = {"kind": ("review_json", "$.kind"), "blocking": ("review_json", "$.blocking"),
                "request_seq": ("review_json", "$.native_record_ref.seq"),
                "request_event": ("review_json", "$.native_record_ref.event_id")}
        for table, codex in (("interaction", False), ("codex_interaction", True)):
            for row in self.rows(table, columns, json_fields=refs):
                operation = operations.get((row["task_id"], row["operation_id"]))
                if operation is None or codex != (operation["provider"] == "codex"):
                    continue
                row["provider"] = operation["provider"]
                row["caller_family"] = operation.get("caller_family")
                row["connection_id"] = row["connection_id"] or operation.get("connection_id")
                row["created_at"] = row["created_at"] or self._event_time(row, row["request_seq"], row["request_event"])
                reply = replies.get((row["provider"], row["task_id"], row["request_id"]))
                if (reply and reply["phase"] in ("sent", "confirmed") and reply["write_status"] == "written"
                        and (reply["operation_id"], reply["turn_id"]) == (row["operation_id"], row["turn_id"])):
                    row["answered_at"] = row["answered_at"] or self._event_time(row, reply["write_seq"], reply["write_event"])
                yield row

    def notification_rows(self, operations, origins):
        scope = ("provider", "task_id", "operation_id")
        subs = {}
        for row in self.rows("v026_subscription", (*scope, "ticket", "state", "origin_invocation_id", "connection_id",
                                                    "host", "channel", "bound_at", "created_at", "watch_loss_count"), json_fields={
            "watch_loss_binding": ("binding_json", "$.watch_loss_count"),
            "watch_loss_schedule": ("schedule_json", "$.watch_loss_count"),
        }):
            if operation_key(row) in operations:
                origin = origins.get(row["origin_invocation_id"], {})
                row["invocation_id"] = row["origin_invocation_id"]
                row["created_at"] = row["created_at"] or origin.get("received_at")
                row["caller_family"] = row["host"]
                row["watch_loss_count"] = next((row[key] for key in
                    ("watch_loss_count", "watch_loss_binding", "watch_loss_schedule") if row[key] is not None), None)
                subs[row["ticket"]] = row
        events = {row["event_id"]: row for row in self.rows("v026_event", (*scope, "event_id", "recorded_at"))
                  if operation_key(row) in operations}
        deliveries = []
        for row in self.rows("v026_delivery", (*scope, "ticket", "event_id", "state", "observed_at"), json_fields={
            "delivery_at": ("delivery_json", "$.observed_at"),
        }):
            if operation_key(row) in operations:
                sub = subs.get(row["ticket"], {})
                event = events.get(row["event_id"], {})
                row.update({field: sub.get(field) for field in ("connection_id", "invocation_id", "caller_family")})
                row["observed_at"] = row["observed_at"] or row["delivery_at"] or event.get("recorded_at")
                deliveries.append(row)
        # Older Claude watchers store their counters in the legacy subscription binding.
        legacy = []
        for table, provider in (("host_subscription", None), ("codex_host_subscription", "codex")):
            for row in self.rows(table, ("task_id", "operation_id", "ticket", "host", "origin_invocation_id"), json_fields={
                "watch_loss_count": ("binding_json", "$.watch_loss_count"),
                "watch_until": ("binding_json", "$.watch_until"),
                "loss_at": ("binding_json", "$.watch_last_loss.detected_at"),
            }):
                op = operations.get((row["task_id"], row["operation_id"]))
                if (op is None or (op["provider"] == "codex") != (provider == "codex") or row["host"] != "claude"
                        or row["watch_loss_count"] is None and row["watch_until"] is None):
                    continue
                origin = origins.get(row["origin_invocation_id"], {})
                row.update(provider=op["provider"], caller_family="claude", invocation_id=row["origin_invocation_id"],
                           connection_id=origin.get("connection_id"), created_at=origin.get("received_at"))
                if row["watch_loss_count"] is None:
                    row["watch_loss_count"] = 0
                if row["ticket"] in subs:
                    sub = subs[row["ticket"]]
                    if sub["watch_loss_count"] is None:
                        sub.update(watch_loss_count=row["watch_loss_count"], loss_at=row["loss_at"])
                else:
                    legacy.append(row)
        return list(subs.values()), deliveries, legacy
