"""Durable v0.2.6 records. Each write uses its caller's SQLite transaction."""

import json

from chancery.common import ToolError, dumps, utc_now

from .v026 import AdmissionRecord, Capacity, CapacityOwner, OperationRef
from .v026_notifications import notifications
from .v026_schema import ensure_operation_scheduling
from .v026_scheduling import ExecutionCapacity, clear_pause


def parts(operation):
    return operation.provider, operation.task_id, operation.operation_id


def operation_tables(provider):
    return ("codex_operation", "codex_action", "codex_task_turn") if provider == "codex" else (
        "operation", "action", "turn",
    )


def _binding_matches(operation, binding):
    return all(binding.get(key) == value for key, value in zip(
        ("provider", "task_id", "operation_id"), parts(operation),
    ))


def _evidence_time(db, operation, evidence, *, turn_id=None):
    root = db.execute("SELECT state_root_id FROM v025_settings").fetchone()
    _check_evidence_binding(root, operation, evidence, turn_id)
    return evidence.get("observed_at") or utc_now()


def _check_evidence_binding(root, operation, evidence, turn_id):
    binding = evidence["binding"]
    if (root is None or binding.get("state_root_id") != root[0] or not _binding_matches(operation, binding)
            or turn_id is not None and binding.get("turn_id") != turn_id):
        raise ValueError("Evidence belongs to another operation or turn")


def _row(db, table, operation):
    return db.execute(f"SELECT * FROM {table} WHERE provider=? AND task_id=? AND operation_id=?", parts(operation)).fetchone()


class Admissions:
    def replay(self, db, key):
        table, _, _ = operation_tables(key.provider)
        row = db.execute(f"""
            SELECT o.*, s.fingerprint_version, s.prompt_action_id, s.policy_revision, s.route_id,
                   s.caller_family, s.label, s.selection_json
            FROM {table} o LEFT JOIN v026_operation s USING(provider,task_id,operation_id)
            WHERE o.provider=? AND o.kind=? AND o.request_key=?
        """, (key.provider, key.kind, key.request_key)).fetchone()
        if row is None:
            return None
        version = row["fingerprint_version"] or 1
        expected = key.fingerprint if key.fingerprint_version == version else key.legacy_fingerprint if version == 1 else None
        if expected is None or row["fingerprint"] != expected:
            raise ToolError("request_key_conflict", "Request key is already bound to other inputs",
                            provider=key.provider, request_key=key.request_key)
        return AdmissionRecord(
            OperationRef(row["provider"], row["task_id"], row["operation_id"]), row["prompt_action_id"],
            row["policy_revision"], row["route_id"], row["caller_family"], row["accepted_at"], row["label"],
            json.loads(row["selection_json"]) if row["selection_json"] is not None else None,
        )

    def capacity(self, db, *, limit, provider=None):
        owners = tuple(
            CapacityOwner(OperationRef(row["provider"], row["task_id"], row["operation_id"]),
                          row["caller_family"] or "unknown", row["started_at"], row["state"] == "held_unknown",
                          row["label"], row["hold_reason"])
            for row in db.execute("""
                SELECT c.*, o.caller_family, o.label,
                  coalesce(json_extract(a.outcome_json,'$.capacity_hold_reason'),
                           json_extract(k.outcome_json,'$.capacity_hold_reason'),
                           CASE WHEN c.state='held_unknown' THEN 'native_prompt_send_unknown'
                                WHEN coalesce(json_extract(a.outcome_json,'$.observation_end_basis'),
                                              json_extract(k.outcome_json,'$.observation_end_basis')) IS NOT NULL
                                 AND coalesce(json_extract(t.native_binding_json,'$.writer_process_identity'),
                                              json_extract(n.native_binding_json,'$.writer_process_identity')) IS NULL
                                THEN 'native_process_identity_unavailable' END) AS hold_reason
                FROM v026_capacity c
                JOIN v026_operation o USING(provider,task_id,operation_id)
                LEFT JOIN operation a ON c.provider<>'codex' AND a.operation_id=c.operation_id
                LEFT JOIN codex_operation k ON c.provider='codex' AND k.operation_id=c.operation_id
                LEFT JOIN turn t ON t.operation_id=a.operation_id
                LEFT JOIN codex_task_turn n ON n.operation_id=k.operation_id
                WHERE c.state IN ('held','held_unknown')
            """ + (" AND c.provider=?" if provider is not None else "") + " ORDER BY c.started_at,c.operation_id",
                (provider,) if provider is not None else ())
        )
        active = len(owners)
        return Capacity(limit, active, sum(owner.send_unknown for owner in owners),
                        None if limit is None else max(0, limit - active), owners)

    @staticmethod
    def held_operations(db, task):
        return [
            row[0] for row in db.execute("""
                SELECT operation_id FROM v026_capacity
                WHERE provider=? AND task_id=? AND state IN ('held','held_unknown')
                ORDER BY started_at,operation_id
            """, (task["provider"], task["task_id"]))
        ]

    def require_available(self, db, limit):
        if limit is not None:
            active, uncertain = db.execute("""
                SELECT count(*), coalesce(sum(state='held_unknown'),0)
                FROM v026_capacity WHERE state IN ('held','held_unknown')
            """).fetchone()
            if active >= limit:
                raise ToolError("capacity_reached", "The shared state root has no available delegation slots",
                                scope="state_root", limit=limit, active=active, uncertain=uncertain, available=0)

    def blocked_capacity(self, db, *, root, policy, provider, caller, revision):
        limit = policy.max_active
        if policy.concurrency is None:
            try:
                self.require_available(db, limit)
            except ToolError:
                return self.capacity(db, limit=limit)
            return None
        capacity = ExecutionCapacity(db, root, policy, caller, admitting=provider)
        if capacity.pool(provider)["eligible_now"]:
            return None
        # The decision is fixed. The refusal also reports execution counts
        # for layers that did not need claim verification to decide.
        capacity.verify_pauses(root)
        limit, active, uncertain, details = capacity.refusal(provider, revision)
        scope = details["limit_scope"]
        owners = self.capacity(db, limit=limit, provider=provider if scope == "provider_execution" else None).owners
        return Capacity(limit, active, uncertain, 0,
                        tuple(owner for owner in owners if capacity.blocks_owner(scope, provider, owner)), details)

    def reserve(self, db, key, record, *, limit, policy=None, root=None, caller=None):
        if not db.in_transaction:
            raise RuntimeError("Admission must share the operation transaction")
        operation = record.operation
        if policy is None:
            self.require_available(db, limit)
        elif blocked := self.blocked_capacity(db, root=root, policy=policy, provider=operation.provider,
                                              caller=caller, revision=record.policy_revision):
            from chancery.policy.presentation import capacity_error

            raise capacity_error(blocked)
        table, actions, _ = operation_tables(operation.provider)
        bound = db.execute(f"""
            SELECT 1 FROM {table} o JOIN {actions} a USING(task_id,operation_id)
            WHERE o.provider=? AND o.task_id=? AND o.operation_id=? AND o.kind=?
              AND o.request_key=? AND o.fingerprint=? AND a.action_id=? AND a.kind='prompt' AND a.phase='intent'
        """, (*parts(operation), key.kind, key.request_key, key.fingerprint, record.prompt_action_id)).fetchone()
        if operation.provider != key.provider or not bound or record.policy_revision is None or record.selection is None:
            raise ValueError("Admission needs a policy snapshot and the original prompt intent")
        db.execute("""
            INSERT INTO v026_operation(provider,task_id,operation_id,fingerprint_version,prompt_action_id,
               route_id,caller_family,label,policy_revision,selection_json) VALUES (?,?,?,?,?,?,?,?,?,?)
        """, (*parts(operation), key.fingerprint_version, record.prompt_action_id, record.route_id,
              record.caller_family, record.label, record.policy_revision, dumps(record.selection)))
        db.execute("""
            INSERT INTO v026_capacity(provider,task_id,operation_id,started_at,state) VALUES (?,?,?,?,'held')
        """, (*parts(operation), record.accepted_at))
        if policy is not None and policy.concurrency is not None:
            ensure_operation_scheduling(db)
            db.execute("""
                INSERT INTO v026_operation_scheduling(provider,task_id,operation_id,caller_key,
                    caller_granularity,caller_connection_key)
                VALUES(?,?,?,?,?,?)
            """, (*parts(operation), caller.key if caller else None, caller.granularity if caller else "legacy_unknown",
                  caller.connection_key if caller else None))


def _original_turn(db, operation, turn_id):
    _, _, table = operation_tables(operation.provider)
    row = db.execute(f"SELECT * FROM {table} WHERE task_id=? AND operation_id=? AND turn_id=?",
                     (operation.task_id, operation.operation_id, turn_id)).fetchone()
    if row is None:
        raise ValueError("Turn does not belong to the original operation")
    return row


def _original_prompt(db, operation):
    _, table, _ = operation_tables(operation.provider)
    row = db.execute(f"SELECT * FROM {table} WHERE task_id=? AND operation_id=? AND kind='prompt'",
                     (operation.task_id, operation.operation_id)).fetchone()
    if row is None:
        raise ValueError("Operation is missing its original prompt intent")
    return row


class Observations:
    def confirmed_settings(self, db, operation):
        row = db.execute("""
            SELECT o.confirmed_json FROM v026_confirmed_baseline b JOIN v026_operation o USING(provider,task_id,operation_id)
            WHERE b.provider=? AND b.task_id=?
        """, (operation.provider, operation.task_id)).fetchone()
        return json.loads(row[0]) if row and row[0] is not None else None

    def record_setting_effect(self, db, operation, effect):
        _evidence_time(db, operation, effect["evidence"])
        row = _row(db, "v026_operation", operation)
        if row is None:
            raise ValueError("Missing original admission")
        effects = json.loads(row["side_effects_json"])
        for old in effects:
            if old["action_id"] == effect["action_id"] and (old["field"], old["value"]) != (effect["field"], effect["value"]):
                raise ValueError("Settings action reused with another selection")
        if effect not in effects:
            effects.append(effect)
            db.execute("UPDATE v026_operation SET side_effects_json=? WHERE provider=? AND task_id=? AND operation_id=?",
                       (dumps(effects), *parts(operation)))

    def confirm_settings(self, db, operation, fields):
        row = _row(db, "v026_operation", operation)
        if row is None or row["selection_json"] is None:
            raise ValueError("Missing original settings selection")
        resolved = json.loads(row["selection_json"])["settings"]["resolved"]
        if any(key not in fields or fields[key]["value"] != value for key, value in resolved.items()):
            raise ValueError("Confirmed settings differ from the prepared selection")
        for field in fields.values():
            _evidence_time(db, operation, field)
            if field["level"] == "unknown":
                raise ValueError("Settings confirmation is incomplete")
        prompt = _original_prompt(db, operation)
        if prompt["phase"] not in {"sent", "confirmed"}:
            raise ValueError("Original prompt delivery is still unconfirmed")
        db.execute("UPDATE v026_operation SET confirmed_json=? WHERE provider=? AND task_id=? AND operation_id=?",
                   (dumps(fields), *parts(operation)))
        task_table = "codex_task" if operation.provider == "codex" else "task"
        task = db.execute(f"SELECT current_operation_id FROM {task_table} WHERE task_id=?",
                          (operation.task_id,)).fetchone()
        if task and task[0] == operation.operation_id:
            db.execute("""
                INSERT INTO v026_confirmed_baseline VALUES (?,?,?)
                ON CONFLICT(provider,task_id) DO UPDATE SET operation_id=excluded.operation_id
            """, parts(operation))

    def record_configuration(self, db, operation, turn_id, configuration):
        self.write_configuration(db, operation, turn_id, self.prepare_configuration(db, operation, turn_id, configuration))

    def prepare_configuration(self, db, operation, turn_id, configuration):
        _original_turn(db, operation, turn_id)
        root = db.execute("SELECT state_root_id FROM v025_settings").fetchone()
        effective = configuration["effective"]
        groups = (configuration["requested"], configuration["thread_settings"], effective["fields"],
                  *(step["fields"] for step in effective["steps"]))
        for group in groups:
            for field in group.values():
                _check_evidence_binding(root, operation, field, turn_id)
                if field["value"] is None and (field["level"] != "unknown" or not field.get("reason")):
                    raise ValueError("Missing configuration evidence requires an explicit reason")
        allowed = {"native_turn_config", "server_reported", "unknown"}
        if any(field["level"] not in allowed for group in groups[2:] for field in group.values()):
            raise ValueError("Effective configuration must come from the original native turn")
        for step in effective["steps"]:
            if any(field["binding"].get("step_ref") != step["step_ref"] for field in step["fields"].values()):
                raise ValueError("Effective values cannot be combined across steps")
        return root[0], dumps(configuration["requested"]), dumps(configuration["thread_settings"]), dumps(effective)

    def write_configuration(self, db, operation, turn_id, prepared):
        _, _, table = operation_tables(operation.provider)
        valid = db.execute(f"""
            SELECT 1 FROM {table} t JOIN v025_settings s ON s.state_root_id=?
            WHERE (t.task_id,t.operation_id,t.turn_id)=(?,?,?)
        """, (prepared[0], operation.task_id, operation.operation_id, turn_id)).fetchone()
        if valid is None:
            raise ValueError("Evidence belongs to another operation or turn")
        db.execute("""
            INSERT INTO v026_turn_configuration(provider,task_id,operation_id,turn_id,
                        requested_json,thread_settings_json,effective_json) VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(provider,task_id,operation_id,turn_id) DO UPDATE SET
                requested_json=excluded.requested_json,thread_settings_json=excluded.thread_settings_json,
                effective_json=excluded.effective_json
        """, (*parts(operation), turn_id, *prepared[1:]))

    def configuration(self, db, operation, turn_id):
        turn = _original_turn(db, operation, turn_id)
        row = _row(db, "v026_turn_configuration", operation)
        if row is not None and row["effective_json"] != "{}":
            return {"requested": json.loads(row["requested_json"]), "thread_settings": json.loads(row["thread_settings_json"]),
                    "effective": json.loads(row["effective_json"])}
        selected = _row(db, "v026_operation", operation)
        binding = dict(zip(("provider", "task_id", "operation_id"), parts(operation)))
        root = db.execute("SELECT state_root_id FROM v025_settings").fetchone()
        binding.update(state_root_id=root[0], turn_id=turn_id, connection_id=turn["connection_id"])
        reason = "missing_legacy_evidence" if selected is None or selected["selection_json"] is None else "evidence_not_observed"
        missing = dict(value=None, level="unknown", source=None, binding=binding, observed_at=None, reason=reason)
        fields = dict(model=missing, reasoning_effort=missing)
        if operation.provider == "codex":
            fields["service_tier"] = missing
        requested = dict(fields)
        if selected is not None and selected["selection_json"] is not None:
            settings = json.loads(selected["selection_json"])["settings"]
            source, _, _ = operation_tables(operation.provider)
            accepted_at = db.execute(f"SELECT accepted_at FROM {source} WHERE operation_id=?",
                                     (operation.operation_id,)).fetchone()[0]
            requested.update({key: dict(value=value, level="resolved", source=settings["sources"].get(key),
                                         binding=binding, observed_at=accepted_at)
                              for key, value in settings["resolved"].items()})
        return {"requested": requested, "thread_settings": dict(fields), "effective": {"fields": dict(fields), "steps": []}}

    def mark_send_unknown(self, db, operation):
        db.execute("""
            UPDATE v026_capacity SET state='held_unknown' WHERE provider=? AND task_id=? AND operation_id=? AND state='held'
        """, parts(operation))

    @staticmethod
    def _release_row(db, operation, basis, at, evidence_json):
        db.execute("""
            UPDATE v026_capacity SET state='released',released_at=?,release_basis=?,release_evidence_json=?
            WHERE provider=? AND task_id=? AND operation_id=? AND state<>'released'
        """, (at, basis, evidence_json, *parts(operation)))

    def _release(self, db, operation, basis, evidence):
        self._release_row(db, operation, basis, _evidence_time(db, operation, evidence), dumps(evidence))

    def release_saved_terminal(self, db, operation, turn_id):
        """Accept an existing terminal projection, including legacy compact evidence."""
        saved = _row(db, "v026_native_terminal", operation)
        if saved is None:
            return False
        turn = _original_turn(db, operation, turn_id)
        if (saved["turn_id"], saved["kind"]) != (turn_id, turn["terminal_kind"]) or turn["terminal_at"] is None:
            raise ValueError("Saved terminal does not match the original turn")
        self._release_row(db, operation, "native_terminal", saved["observed_at"], saved["evidence_json"])
        return True

    def record_not_sent(self, db, operation, evidence):
        action = _original_prompt(db, operation)
        if action["phase"] != "not_sent":
            raise ValueError("Original prompt is not proven unsent")
        self._release(db, operation, "not_sent", evidence)

    def record_terminal(self, db, operation, turn_id, kind, evidence):
        turn = _original_turn(db, operation, turn_id)
        if turn["terminal_kind"] != kind or turn["terminal_at"] is None:
            raise ValueError("Terminal evidence must match the persisted original terminal")
        at = _evidence_time(db, operation, evidence, turn_id=turn_id)
        db.execute("""
            INSERT INTO v026_turn_configuration(provider,task_id,operation_id,turn_id,
               requested_json,thread_settings_json,effective_json) VALUES (?,?,?,?,'{}','{}','{}')
            ON CONFLICT(provider,task_id,operation_id) DO NOTHING
        """, (*parts(operation), turn_id))
        first = db.execute("""
            INSERT INTO v026_native_terminal VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING RETURNING kind
        """, (*parts(operation), turn_id, kind, at, dumps(evidence))).fetchone()
        if first is None and _row(db, "v026_native_terminal", operation)["kind"] != kind:
            raise ValueError("Conflicting original native terminal kind")
        self._release(db, operation, "native_terminal", evidence)

    def _record_status(self, db, table, operation, state, evidence):
        at = _evidence_time(db, operation, evidence)
        db.execute(f"""
            INSERT INTO {table}(provider,task_id,operation_id,state,reason,observed_at,evidence_json)
            VALUES (?,?,?,?,?,?,?) ON CONFLICT(provider,task_id,operation_id) DO UPDATE SET
                state=excluded.state,reason=excluded.reason,observed_at=excluded.observed_at,evidence_json=excluded.evidence_json
            WHERE excluded.observed_at>={table}.observed_at
        """, (*parts(operation), state, evidence.get("reason"), at, dumps(evidence)))

    def record_outcome(self, db, operation, state, evidence):
        self._record_status(db, "v026_business_outcome", operation, state, evidence)

    def record_settlement(self, db, operation, state, evidence):
        self._record_status(db, "v026_settlement", operation, state, evidence)

    def record_retirement(self, db, operation, receipt):
        at = _evidence_time(db, operation, receipt["evidence"])
        epoch = receipt["owner_epoch"]
        if receipt["evidence"]["binding"].get("owner_epoch") != epoch:
            raise ValueError("Retirement belongs to another writer epoch")
        db.execute("""
            INSERT INTO v026_retirement VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT(provider,task_id,owner_epoch) DO UPDATE SET
                operation_id=excluded.operation_id,state=excluded.state,observed_at=excluded.observed_at,
                write_released_at=coalesce(v026_retirement.write_released_at,excluded.write_released_at),
                evidence_json=excluded.evidence_json
            WHERE v026_retirement.state<>'closed' AND excluded.observed_at>=v026_retirement.observed_at
        """, (*parts(operation), epoch, receipt["state"], at, receipt["write_released_at"], dumps(receipt["evidence"])))

    def retirement(self, db, provider, task_id):
        row = db.execute("""
            SELECT owner_epoch,state,write_released_at,evidence_json FROM v026_retirement
            WHERE provider=? AND task_id=? ORDER BY owner_epoch DESC LIMIT 1
        """, (provider, task_id)).fetchone()
        if row is None:
            return None
        return {**{key: row[key] for key in ("owner_epoch", "state", "write_released_at")},
                "evidence": json.loads(row["evidence_json"])}

    def revoke_task_notifications(self, db, operation):
        tickets = db.execute("""
            SELECT ticket FROM v026_subscription WHERE provider=? AND task_id=? AND state<>'closed'
        """, parts(operation)[:2]).fetchall()
        for (ticket,) in tickets:
            notifications.set_subscription_state(db, ticket, "closed")

    def record_close(self, db, operation, native_state, evidence):
        at = _evidence_time(db, operation, evidence)
        clear_pause(db, operation.provider, operation.task_id, "close")
        db.execute("""
            INSERT INTO v026_task_close VALUES (?,?,?,?,?,?)
            ON CONFLICT(provider,task_id) DO UPDATE SET
                native_state=excluded.native_state,evidence_json=excluded.evidence_json
            WHERE operation_id=excluded.operation_id AND native_state<>'closed' AND excluded.native_state<>'pending'
        """, (*parts(operation), at, native_state, dumps(evidence)))


admissions = Admissions()
observations = Observations()
