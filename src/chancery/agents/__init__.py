"""Read inventory snapshots and select candidates for the current service."""

from collections import defaultdict
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
import json
from pathlib import Path

from chancery.common import dumps
from chancery.state.codex_payload import decode_payload

from .cc_switch import VERSION_FIELDS, current_card_ids, version_observations
from .notes import note_identifiers, private_note_kind, public_note, stored_labels
from .routes import DISPLAY_NAMES, kimi_home_diagnostic, path_failure


OBSERVATION_AGE = timedelta(hours=24)
SETTING_COLUMNS = ("cc_switch_consent", "consent_version", "consent_at", "cc_switch_status",
                   "cc_switch_reason", "cc_switch_observed_at", "inventory_created_at", "last_probe_at")
CAPABILITIES = {
    "codex": ("Codex app-server tasks and follow-up turns.",),
    "kimi": ("Kimi Code ACP tasks, follow-up turns and native questions.",),
    "dsh": ("DeepSeek Harness ACP tasks and follow-up turns.",),
    "agy": ("Antigravity ACP tasks and follow-up turns.",),
}
PROBE_REASONS = {"missing": "program_missing", "not_executable": "not_executable"}
AUTH_UNKNOWN = {"status": "unknown", "source": "terminal", "observed_at": None, "stale": False, "expired": False}


def _cutoff():
    return (datetime.now(UTC) - OBSERVATION_AGE).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _expired(observed_at, cutoff):
    return bool(observed_at and observed_at < cutoff)


def version_observed_at(row):
    # Schema v025 stores a timeout without a conclusion in a placeholder row.
    # Also accept the placeholder encoding used before timeouts were split from expiry.
    if row["stale"] and row["probe"] == "version_failed" and (
        not row["observed_at"] or row["version_attempt_at"] == row["observed_at"]
    ):
        return None
    return row["observed_at"]


def observation(value, source, observed_at):
    return {"value": value, "source": source, "observed_at": observed_at}


def _ambiguous_card_read(read):
    return read and isinstance(read["value"], list) and current_card_ids(read["value"]) is None


def _codex_success_path(db, turn):
    binding = json.loads(turn["native_binding_json"])
    if path := (binding.get("program") or {}).get("path"):
        return path
    rows = db.execute("""
        SELECT e.*,c.binding_event_id FROM codex_evidence e JOIN codex_callee_thread c USING(task_id)
        WHERE e.task_id=? AND e.connection_id=? AND e.kind='thread_bound'
        ORDER BY e.event_id
    """, (turn["task_id"], turn["connection_id"]))
    unreadable = False
    for row in rows:
        payload = decode_payload(db, row)
        try:
            event = json.loads(payload) if payload is not None else None
        except ValueError:
            event = None
        if not isinstance(event, dict):
            unreadable = True
            continue
        ref = event.get("native_record_ref")
        if isinstance(ref, dict) and ref.get("event_id") == row["binding_event_id"]:
            program = event.get("codex_app_server")
            if isinstance(program, dict) and (path := program.get("path")) is not None:
                return path
            return (binding.get("agent_route") or {}).get("path")
    if not unreadable:
        return (binding.get("agent_route") or {}).get("path")
    return None


def _successful_turns(db, connection_id=None):
    from chancery.tasks.records import answer_facts, turn_row

    # MCP reports bind success through the original prompt intent and its owner epoch.
    rows = db.execute("""
        SELECT * FROM (
          SELECT b.provider,t.operation_id,json_extract(a.facts_json,'$.agent_route.entry_id') AS entry_id,
                 json_extract(a.facts_json,'$.agent_route.path') AS path,t.terminal_at
            FROM v026_business_outcome b JOIN turn t USING(task_id,operation_id)
            JOIN attachment a ON (a.task_id,a.connection_id)=(t.task_id,t.connection_id)
            WHERE b.state='succeeded' AND t.terminal_kind='native_stop' AND t.terminal_at IS NOT NULL
              AND json_extract(t.outcome_json,'$.stop_reason')='end_turn'
              AND (?1 IS NULL OR EXISTS (
                SELECT 1 FROM action p JOIN call_audit origin
                  ON origin.invocation_id=json_extract(p.target_json,'$.invocation_id')
                WHERE p.scope_key='prompt:' || t.operation_id
                  AND origin.task_id=t.task_id AND origin.operation_id=t.operation_id
                  AND origin.connection_id=?1 AND json_extract(p.target_json,'$.owner_epoch')=a.owner_epoch
              ))
          UNION ALL
          SELECT b.provider,t.operation_id,json_extract(t.native_binding_json,'$.agent_route.entry_id'),
                 NULL, t.terminal_at
            FROM v026_business_outcome b JOIN codex_task_turn t USING(task_id,operation_id)
            WHERE b.provider='codex' AND b.state='succeeded'
              AND t.terminal_kind='native_stop' AND t.terminal_at IS NOT NULL
              AND json_extract(t.outcome_json,'$.stop_reason')='completed'
              AND (?1 IS NULL OR EXISTS (
                SELECT 1 FROM codex_action p JOIN call_audit origin
                  ON origin.invocation_id=json_extract(p.target_json,'$.invocation_id')
                WHERE p.scope_key='prompt:' || t.operation_id
                  AND origin.task_id=t.task_id AND origin.operation_id=t.operation_id
                  AND origin.connection_id=?1
                  AND json_extract(p.target_json,'$.owner_epoch')=json_extract(t.native_binding_json,'$.owner_epoch')
              ))
        ) WHERE entry_id IS NOT NULL
        ORDER BY terminal_at DESC
    """, (connection_id,))
    succeeded = {}
    for row in rows:
        provider = row["provider"]
        turn = turn_row(db, row["operation_id"], provider)
        path = _codex_success_path(db, turn) if provider == "codex" else row["path"]
        key = row["entry_id"], path
        if path is not None and key not in succeeded and answer_facts(db, provider, turn)["final"]:
            succeeded[key] = row["terminal_at"]
    return succeeded


def _catalog_turns(db, provider, route_id, connection_id):
    codex = provider == "codex"
    turns, actions = ("codex_task_turn", "codex_action") if codex else ("turn", "action")
    if codex:
        launch = """
            t.thread_id AS session_id,t.native_turn_id,w.owner_epoch,
            json_extract(t.native_binding_json,'$.agent_route.entry_id') AS entry_id,
            json_extract(t.native_binding_json,'$.agent_route.path') AS route_path,
            json_extract(t.native_binding_json,'$.program.path') AS program_path,
            json_extract(t.native_binding_json,'$.program.mode') AS program_mode,
            json_extract(t.native_binding_json,'$.program_identity') AS program_identity,
            json_extract(t.outcome_json,'$.final')=1 AND t.answer_characters>0
              AND json_type(t.outcome_json,'$.answer_ref')='object'
              AND coalesce(json_extract(t.outcome_json,'$.answer_conflict'),0)=0
              AND coalesce(json_extract(t.outcome_json,'$.readable_reply'),0)=1 AS proved_answer
        """
        native = "LEFT JOIN codex_connection w ON (w.task_id,w.connection_id)=(t.task_id,t.connection_id)"
    else:
        launch = """
            n.native_session_id AS session_id,NULL AS native_turn_id,w.owner_epoch,
            json_extract(w.facts_json,'$.agent_route.entry_id') AS entry_id,
            json_extract(w.facts_json,'$.agent_route.path') AS route_path,
            json_extract(w.facts_json,'$.agent_route.path') AS program_path,
            'acp' AS program_mode,
            CASE WHEN json_extract(t.native_binding_json,'$.program_identity')
                      <> json_extract(w.facts_json,'$.program_identity') THEN NULL
                 ELSE coalesce(json_extract(t.native_binding_json,'$.program_identity'),
                               json_extract(w.facts_json,'$.program_identity')) END AS program_identity,
            1 AS proved_answer
        """
        native = """
            LEFT JOIN attachment w ON (w.task_id,w.connection_id)=(t.task_id,t.connection_id)
            LEFT JOIN native_session n ON (n.task_id,n.session_key)=(t.task_id,t.session_key)
        """
    return db.execute(f"""
        SELECT o.provider,o.route_id,t.task_id,t.operation_id,t.turn_id,t.connection_id,t.prompt_rpc_json,
               json_extract(t.native_binding_json,'$.owner_epoch') AS turn_epoch,
               a.connection_id AS caller_connection,
               json_extract(p.target_json,'$.owner_epoch') AS prompt_epoch,
               json_extract(p.target_json,'$.connection_id') AS prompt_connection,
               b.state AS business_state,b.observed_at,b.evidence_json,c.effective_json,
               {launch}
        FROM v026_operation o
        JOIN {turns} t ON (t.task_id,t.operation_id)=(o.task_id,o.operation_id)
        LEFT JOIN v026_business_outcome b ON (b.provider,b.task_id,b.operation_id)=(o.provider,o.task_id,o.operation_id)
        LEFT JOIN v026_turn_configuration c
          ON (c.provider,c.task_id,c.operation_id,c.turn_id)=(o.provider,t.task_id,t.operation_id,t.turn_id)
        LEFT JOIN {actions} p ON p.action_id=o.prompt_action_id AND p.kind='prompt'
          AND (p.task_id,p.operation_id,p.turn_id)=(t.task_id,t.operation_id,t.turn_id)
        LEFT JOIN call_audit a ON a.invocation_id=json_extract(p.target_json,'$.invocation_id')
          AND (a.provider,a.task_id,a.operation_id)=(o.provider,t.task_id,t.operation_id)
          AND a.tool IN ('dispatch','followup')
        {native}
        WHERE o.provider=? AND (o.route_id=? OR o.route_id IS NULL)
          AND (a.connection_id=? OR a.connection_id IS NULL)
          AND t.terminal_kind='native_stop' AND t.terminal_at IS NOT NULL
          AND json_extract(t.outcome_json,'$.stop_reason')=?
          AND (b.state='succeeded' OR o.fingerprint_version=1 AND b.state IS NULL)
    """, (provider, route_id, connection_id, "completed" if codex else "end_turn"))


def _effectiveness_binding(db, row, root_id):
    """Check original-turn identity. A recovered Codex reader can prove the same turn."""
    scope = {key: row[key] for key in ("provider", "task_id", "operation_id", "turn_id")}
    scope.update(state_root_id=root_id, native_session_id=row["session_id"],
                 prompt_rpc_id=json.loads(row["prompt_rpc_json"]))
    if row["provider"] == "codex":
        scope["native_turn_id"] = row["native_turn_id"]
    writer = row["connection_id"], row["owner_epoch"]
    connections = {writer: True}

    def matches(evidence):
        saved = evidence.get("binding") or {}
        if any(saved.get(key) != value for key, value in scope.items()):
            return False
        owner = saved.get("connection_id"), saved.get("owner_epoch")
        if owner not in connections:
            connections[owner] = row["provider"] == "codex" and db.execute("""
                SELECT 1 FROM codex_connection WHERE (task_id,connection_id,owner_epoch)=(?,?,?)
            """, (row["task_id"], *owner)).fetchone() is not None
        return connections[owner]

    return matches


def _effective_fields(effective, matches):
    def observed(name, fact):
        return (isinstance(fact, dict) and fact.get("level") in {"native_turn_config", "server_reported"}
                and isinstance(fact.get("value"), str) and bool(fact["value"])
                and isinstance(fact.get("source"), str) and bool(fact["source"])
                and (name != "service_tier" or fact["source"] == "turn_context") and matches(fact))

    fields = effective.get("fields") or {}
    steps = effective.get("steps") or ()
    actual, partial_tiers = {}, set()
    for name in ("model", "reasoning_effort", "service_tier"):
        fact = fields.get(name)
        bound = observed(name, fact)
        step_facts = [step["fields"].get(name) for step in steps]
        observed_steps = [part["value"] for part in step_facts if observed(name, part)]
        values = set(observed_steps)
        if bound:
            values.add(fact["value"])
        if name == "service_tier":
            partial_tiers = values
        if bound and len(values) == 1 and len(observed_steps) == len(step_facts):
            actual[name] = fact
    return actual, partial_tiers


def read_catalog_effectiveness(db, route, observation, *, connection_id, route_id=None):
    """Read original business and execution facts in one catalog-only snapshot."""
    from .catalog import RouteEffectiveness

    if observation is None:
        return None
    if connection_id is None or not observation.program_identity:
        return RouteEffectiveness(complete=False)
    path, mode, identity = observation.program
    root = db.execute("SELECT state_root_id FROM v025_settings WHERE singleton=1").fetchone()
    effectiveness = RouteEffectiveness(complete=root is not None, program=observation.program)
    if root is None:
        return effectiveness
    for row in _catalog_turns(db, route.family, route_id or "default", connection_id):
        if (row["entry_id"] not in (None, route.entry_id)
                or row["route_path"] not in (None, path) or row["program_path"] not in (None, path)
                or row["program_mode"] not in (None, mode)
                or (row["program_identity"] and row["program_identity"] != identity)):
            continue
        complete = (
            row["entry_id"] == route.entry_id and row["route_path"] == row["program_path"] == path
            and row["program_mode"] == mode and row["program_identity"] == identity and row["route_id"] is not None
            and row["caller_connection"] == connection_id
            and row["connection_id"] == row["prompt_connection"]
            and row["owner_epoch"] is not None and row["owner_epoch"] == row["prompt_epoch"] == row["turn_epoch"]
            and row["session_id"] is not None and row["prompt_rpc_json"] is not None and row["proved_answer"]
            and (route.family != "codex" or row["native_turn_id"] is not None)
            and row["business_state"] == "succeeded"
        )
        if not complete:
            effectiveness.complete = False
            continue
        matches = _effectiveness_binding(db, row, root[0])
        if not matches(json.loads(row["evidence_json"])):
            effectiveness.complete = False
            continue
        actual, partial_tiers = _effective_fields(json.loads(row["effective_json"] or "{}"), matches)
        evidence = {"state": "succeeded", "source": "v026_business_outcome", "observed_at": row["observed_at"],
                    "ref": {key: row[key] for key in ("task_id", "operation_id", "turn_id")}}
        effectiveness.observe(evidence, actual, partial_tiers)
    return effectiveness


def read_inventory(state, *, include_success=False, success_connection=None, db=None):
    """Return a private snapshot or None when no full probe has published a list."""
    cutoff = _cutoff()
    with (state.read() if db is None else nullcontext(db)) as db:
        settings = db.execute("SELECT * FROM v025_settings WHERE singleton=1").fetchone()
        if settings["inventory_created_at"] is None:
            return None
        inventory_settings = {key: settings[key] for key in SETTING_COLUMNS}
        if (settings["cc_switch_consent"] == "yes" and settings["cc_switch_observed_at"]
                and db.execute("SELECT 1 FROM sqlite_schema WHERE name='v025_cc_switch_versions'").fetchone()):
            versions = db.execute(
                "SELECT app_version,build_version,user_version FROM v025_cc_switch_versions "
                "WHERE singleton=1 AND observed_at=?", (settings["cc_switch_observed_at"],),
            ).fetchone()
            if versions is not None:
                inventory_settings.update({f"cc_switch_{key}": value
                                           for key, value in version_observations(dict(versions)).items()})
        succeeded = _successful_turns(db, success_connection) if include_success else {}
        success_source = "bound_native" if success_connection is not None else "task_records"
        launches = {}
        if db.execute("SELECT 1 FROM sqlite_schema WHERE name='v025_program_launch_observation'").fetchone():
            launches = {(row["entry_id"], row["path"]): row["started_at"]
                        for row in db.execute("SELECT * FROM v025_program_launch_observation")}
        programs = defaultdict(list)
        for row in db.execute("SELECT * FROM v025_program_observation ORDER BY entry_id,path"):
            program = {key: row[key] for key in ("path", "version", "probe", "source", "observed_at")}
            observed_at = version_observed_at(row)
            program["observed_at"] = observed_at
            if row["stale"]:
                program["version_probe_timed_out"] = True
                started_at = launches.get((row["entry_id"], row["path"]))
                if observed_at is None:
                    started_at = max(started_at or "", row["observed_at"])
                if started_at and started_at > (observed_at or ""):
                    program["started_at"] = started_at
                    if row["probe"] in PROBE_REASONS:
                        program["observed_at"] = None
                if program["observed_at"] is None:
                    program["probe"] = "timeout"
            program["expired"] = _expired(program["observed_at"], cutoff)
            program["stale"] = bool(row["stale"]) or program["expired"]
            auth = json.loads(row["auth_json"]) if row["auth_json"] else AUTH_UNKNOWN.copy()
            auth["expired"] = _expired(auth["observed_at"], cutoff)
            auth["stale"] = bool(row["auth_stale"]) or auth["expired"]
            if row["auth_stale"]:
                auth["probe_timed_out"] = True
            program["auth"] = auth
            latest = succeeded.get((row["entry_id"], row["path"]))
            program["last_success_at"] = observation(latest or "unknown", success_source, latest)
            programs[row["entry_id"]].append(program)
        entries = []
        consent = settings["cc_switch_consent"]
        for row in db.execute("SELECT * FROM v025_agent_entry ORDER BY family,home,profile"):
            entry = {key: row[key] for key in ("entry_id", "family", "home", "profile", "source", "observed_at",
                                              "last_program_path")}
            labels = stored_labels(row, cards_allowed=consent == "yes")
            read = labels["cc_switch"]
            if read and read["observed_at"] == settings["cc_switch_observed_at"] and _ambiguous_card_read(read):
                inventory_settings.update(cc_switch_status="unknown", cc_switch_reason="ambiguous_card_identity")
            entry.update(
                role="caller_only" if row["family"] == "claude" else "callee",
                programs=programs[row["entry_id"]], model_preferences=None,
                note=json.loads(row["note_json"]) if row["note_json"] else None,
                **labels,
            )
            entries.append(entry)
        return {"entries": entries, "settings": inventory_settings}


def put_entry(db, route, observed_at, *, observed_program=False):
    db.execute(
        "INSERT INTO v025_agent_entry(entry_id,family,home,profile,source,observed_at,last_program_path) "
        "VALUES (?,?,?,?,?,?,?) ON CONFLICT(entry_id) DO NOTHING",
        (route.entry_id, route.family, route.home, route.profile, route.source, observed_at,
         route.path if observed_program else None),
    )


def mark_alias_stale(db, entry_id):
    db.execute("UPDATE v025_agent_entry SET alias_json=json_set(alias_json,'$.stale',json('true')) "
               "WHERE entry_id=? AND alias_json IS NOT NULL", (entry_id,))


def put_program(db, route, version, probe, source, observed_at, *, attempted_at=None, stale=False, file_identity=None):
    if route.path is None:
        return
    identity_column, identity_value, identity_update, extra = "", "", "", ()
    if file_identity is not None:
        from chancery.state.v025_extension import ensure_program_file_identity

        ensure_program_file_identity(db)
        identity_column, identity_value = ",file_identity", ",?"
        identity_update, extra = ",file_identity=excluded.file_identity", (file_identity,)
    db.execute(
        "INSERT INTO v025_program_observation(entry_id,path,version,probe,source,observed_at,version_attempt_at,stale"
        f"{identity_column}) VALUES (?,?,?,?,?,?,?,?{identity_value}) ON CONFLICT(entry_id,path) DO UPDATE SET version=excluded.version,"
        "probe=excluded.probe,source=excluded.source,observed_at=excluded.observed_at,"
        f"version_attempt_at=excluded.version_attempt_at,stale=excluded.stale{identity_update} "
        "WHERE excluded.version_attempt_at >= v025_program_observation.version_attempt_at "
        "OR (excluded.source!='service_start' AND v025_program_observation.source='service_start')",
        (route.entry_id, route.path, version, probe, source, observed_at, attempted_at or observed_at, int(stale), *extra),
    )


def _program_reason(program, path):
    if failure := path_failure(path):
        return PROBE_REASONS[failure]
    if program is None:
        return "probe_pending"
    if reason := PROBE_REASONS.get(program["probe"]):
        return reason
    auth = program["auth"]
    if auth["status"] in {"logged_out", "auth_required"} and not auth["expired"]:
        return auth["status"]
    return None


def _ranking(route, program, caller_family):
    if route.family == "claude":
        return "caller_only"
    if reason := _program_reason(program, route.path):
        return reason
    if caller_family == route.family:
        return "same_family"
    return None


def _routed_program(route, program, startup):
    if startup is None or startup["path"] != route.path:
        if program and (failure := path_failure(route.path)):
            return {**program, "probe": failure, "stale": True}
        return program

    timed_out = startup["probe"] == "timeout"
    startup_timeout = {"stale": True, "startup_probe_timed_out": True} if timed_out else {}
    terminal = program if program and program["source"] != "service_start" else None
    if terminal:
        # A more recent launch result can supersede an old path failure.
        if terminal["probe"] in PROBE_REASONS:
            if terminal["observed_at"] >= startup["observed_at"] or (
                timed_out and not startup.get("started_on_timeout")
            ):
                return terminal | startup_timeout
        elif (startup["probe"] in PROBE_REASONS
              and (terminal.get("started_at") or terminal["observed_at"] or "") > startup["observed_at"]):
            return terminal
        elif timed_out and terminal["probe"] != "timeout":
            return terminal | startup_timeout

    # Startup is specific to this service's executable and environment.
    # Authentication and successful turns are separate observations.
    expired = not timed_out and _expired(startup["observed_at"], _cutoff())
    terminal_timeout = bool(terminal and terminal.get("version_probe_timed_out"))
    result = {
        **startup, "expired": expired, "stale": expired or timed_out or terminal_timeout,
        "auth": program["auth"] if program else AUTH_UNKNOWN,
        "last_success_at": program["last_success_at"] if program else observation("unknown", "task_records", None),
    }
    if terminal_timeout:
        result["version_probe_timed_out"] = True
    if timed_out:
        result["startup_probe_timed_out"] = True
        result["observed_at"] = None
    return result


def _bound_success(program):
    success = program["last_success_at"]
    return success if success["source"] == "bound_native" else observation("unknown", "bound_native", None)


def route_rows(inventory, routes, caller_family, service_programs=None, observations=None, *, observed=None):
    entries = {entry["entry_id"]: entry for entry in inventory["entries"]}
    service_programs = service_programs or {}
    for family, route in routes.items():
        entry = entries.get(route.entry_id)
        program = None
        if entry is not None:
            previous = next((item for item in entry["programs"] if item["path"] == route.path), None)
            program = _routed_program(route, previous, service_programs.get(family))
        if program is not None and (observations is not None or family == "agy" and observed and family in observed):
            native = observations.get(route) if observed is None else observed.get(family)
            auth = {**AUTH_UNKNOWN, "source": "bound_native"}
            success = _bound_success(program)
            if native is not None:
                auth = {**auth, "status": native.auth, "observed_at": native.auth_stamp}
                if any(item.usable is True for item in native.combinations):
                    success = observation(native.observed_at, "bound_native", native.observed_at)
            program = {**program, "auth": auth, "last_success_at": success}
        yield family, entry, program, _ranking(route, program, caller_family)


def _inventory_note_identifiers(inventory):
    entries = inventory["entries"]
    return note_identifiers(entries, (program["path"] for entry in entries for program in entry["programs"]))


def select_candidates(inventory, routes, caller_family, *, service_programs=None, observations=None, routed=None):
    """Return safe candidate summaries and family-level exclusion reasons for C."""
    if inventory is None:
        return None
    candidates, unavailable = [], {}
    identifiers = _inventory_note_identifiers(inventory)
    if routed is None:
        routed = route_rows(inventory, routes, caller_family, service_programs, observations)
    for family, entry, program, reason in routed:
        if reason is not None:
            unavailable[family] = reason
            continue
        capabilities = [{"text": text, "source": "adapter"} for text in CAPABILITIES[family]]
        if note := public_note(entry["note"], identifiers):
            capabilities.append({"text": note["value"], "source": "user"})
        auth = program["auth"]
        candidate = {"family": family, "display_name": DISPLAY_NAMES[family],
                     "capability_summary": capabilities,
                     "auth": {"status": auth["status"], "stale": auth["expired"]}}
        if auth.get("probe_timed_out"):
            candidate["auth"]["probe_timed_out"] = True
        for flag in ("startup_probe_timed_out", "version_probe_timed_out"):
            if program.get(flag):
                candidate[flag] = True
        candidates.append(candidate)
    return {"candidates": candidates, "unavailable": unavailable}


def _public_program(program):
    fields = ("version", "probe", "source", "observed_at", "stale", "expired", "version_probe_timed_out",
              "startup_probe_timed_out")
    return {key: program[key] for key in fields if key in program}


def _public_entry(entry, reason, program, identifiers):
    data = {key: entry[key] for key in ("entry_id", "family", "role", "profile", "source", "observed_at",
                                      "model_preferences")}
    data["note"] = public_note(entry["note"], identifiers)
    data["last_success_at"] = program["last_success_at"] if program else observation("unknown", "task_records", None)
    auth = program["auth"] if program else AUTH_UNKNOWN
    data["auth"] = {key: auth[key] for key in ("status", "method", "native_status", "source", "observed_at", "stale",
                                             "expired", "probe_timed_out")
                    if key in auth}
    data["programs"] = [_public_program(program)] if program else []
    data["dispatchable"] = reason is None
    if reason is not None:
        data["reason"] = reason
    return data


def public_inventory(inventory, routes, caller_family, state_root_id, *, service_programs=None, codex_app_server=None,
                     observations=None, routed=None):
    if inventory is None:
        return {"state_root_id": state_root_id, "inventory_present": False, "entries": [],
                "cc_switch": {"consent": "unset"}}
    active = []
    identifiers = _inventory_note_identifiers(inventory)
    if routed is None:
        routed = route_rows(inventory, routes, caller_family, service_programs, observations)
    for family, entry, program, reason in routed:
        if entry is None:
            active.append({"family": family, "dispatchable": False, "reason": reason})
        else:
            data = _public_entry(entry, reason, program, identifiers)
            if family == "codex" and codex_app_server is not None and (app := next(
                (item for item in entry["programs"] if item["path"] == codex_app_server), None,
            )):
                app_success = app["last_success_at"] if observations is None else _bound_success(app)
                data["app_server"] = {**_public_program(app), "last_success_at": app_success}
            active.append(data)
    settings = inventory["settings"]
    cc_switch = {"consent": settings["cc_switch_consent"], "source": "user", "observed_at": settings["consent_at"]}
    if settings["cc_switch_consent"] == "yes" and settings["cc_switch_observed_at"]:
        cc_switch.update(read_source="cc_switch", read_observed_at=settings["cc_switch_observed_at"])
        fields = ("status", "reason", *VERSION_FIELDS)
        cc_switch.update({key: settings[f"cc_switch_{key}"] for key in fields
                          if settings.get(f"cc_switch_{key}") is not None})
    return {"state_root_id": state_root_id, "inventory_present": True, "entries": active,
            "cc_switch": cc_switch}


def local_inventory(inventory, *, include_agy=False):
    if inventory is None:
        return {"scope": "inventory_only", "inventory_present": False, "entries": [], "cc_switch": {"consent": "unset"}}
    entries = [entry.copy() for entry in inventory["entries"] if entry["family"] != "agy" or include_agy]
    identifiers = _inventory_note_identifiers(inventory)
    for entry in entries:
        if (note := entry["note"]) and (kind := private_note_kind(note["value"], identifiers)):
            entry["note"] = None
            entry["note_omitted_reason"] = kind
        if _ambiguous_card_read(entry["cc_switch"]):
            entry["cc_switch"] = {**entry["cc_switch"], "value": "unknown"}
            if entry["alias"]:
                entry["alias"] = {**entry["alias"], "stale": True}
        path = entry.pop("last_program_path")
        account_programs = [
            item for item in entry["programs"]
            if entry["family"] != "codex" or Path(item["path"]).name != "codex-app-server"
        ]
        program = max(account_programs, key=lambda p: p["observed_at"] or "", default=None)
        entry["auth"] = program["auth"] if program else AUTH_UNKNOWN.copy()
        entry["last_success_at"] = program["last_success_at"] if program else observation("unknown", "task_records", None)
        if entry["role"] == "caller_only":
            entry["reason"] = "caller_only"
        elif not any(_program_reason(item, item["path"]) is None for item in account_programs):
            entry["reason"] = _program_reason(program, path)
    return {"scope": "inventory_only", "inventory_present": True, "entries": entries, "settings": inventory["settings"],
            "diagnostics": [message] if (message := kimi_home_diagnostic()) else []}
