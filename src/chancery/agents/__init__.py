"""Read inventory snapshots and select candidates for the current service."""

from collections import defaultdict
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path

from chancery.providers import ADAPTED_EXECUTORS
from chancery.state.modeb_schema import load_json, read_meta

from .cc_switch import VERSION_FIELDS, current_card_ids, version_observations
from .notes import filter_inventory_notes, note_identifiers, private_note_kind, public_note
from .routes import DISPLAY_NAMES, kimi_home_diagnostic, path_failure


OBSERVATION_AGE = timedelta(hours=24)
SETTING_COLUMNS = ("cc_switch_consent", "consent_version", "consent_at", "cc_switch_status",
                   "cc_switch_reason", "cc_switch_observed_at", "inventory_created_at", "last_probe_at")
CAPABILITIES = {
    "codex": ("Codex app-server tasks and follow-up turns.",),
    "kimi": ("Kimi Code ACP tasks, follow-up turns and native questions.",),
    "dsh": ("DeepSeek Harness ACP tasks and follow-up turns.",),
    "grok": ("Grok Build ACP tasks and follow-up turns.",),
    "agy": ("Antigravity ACP tasks and follow-up turns.",),
}
PROBE_REASONS = {"missing": "program_missing", "not_executable": "not_executable"}
AUTH_UNKNOWN = {"status": "unknown", "source": "terminal", "observed_at": None, "stale": False, "expired": False}
MODEB_INVENTORY_CONFIG = "config/settings"


def _cutoff():
    return (datetime.now(UTC) - OBSERVATION_AGE).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _expired(observed_at, cutoff):
    return bool(observed_at and observed_at < cutoff)


def observation(value, source, observed_at):
    return {"value": value, "source": source, "observed_at": observed_at}


def _ambiguous_card_read(read):
    return read and isinstance(read["value"], list) and current_card_ids(read["value"]) is None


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


def _modeb_stamp(value):
    return (datetime.fromtimestamp(value / 1_000_000, UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
            if value is not None else None)


def _modeb_us(stamp):
    return round(datetime.fromisoformat(stamp).timestamp() * 1_000_000)


def _modeb_inventory_rows(db, kind):
    for key, raw in db.execute("SELECT k,value FROM state_meta WHERE ns='inventory' AND k GLOB ? ORDER BY k",
                               (f"{kind}/*",)):
        yield key, load_json(raw)


def _modeb_inventory_settings(config):
    return {"cc_switch_consent": "unset", "consent_at": None, "managed_paths": {}, "cc_switch_versions": [],
            **(config or {}).get("settings", {})}


def _modeb_user_field(settings, field):
    value = settings.get(field)
    if value is None:
        return None
    saved = next((item for item in settings.get("user_fields", [])
                  if isinstance(item, dict) and item.get("field") == field), {})
    result = observation(value, "user", saved.get("observed_at"))
    if field == "alias":
        result.update(confirmed_at=saved.get("confirmed_at", result["observed_at"]), stale=saved.get("stale", False))
    return result


def _set_modeb_user_field(settings, field, value, observed_at, *, stale=False):
    # The shared label values stay plain strings. Keep local observation details alongside them.
    fields = [item for item in settings.get("user_fields", [])
              if item != field and (not isinstance(item, dict) or item.get("field") != field)]
    if value is not None:
        saved = {"field": field, "observed_at": observed_at}
        if field == "alias":
            saved["stale"] = stale
            if stale and (previous := _modeb_user_field(settings, field)) and previous["value"] == value:
                saved["confirmed_at"] = previous["confirmed_at"]
        fields.append(saved)
    settings.update({field: value, "user_fields": fields})


def _modeb_successful_turns(db, connection_id):
    from chancery.state.modeb_projection import turn_program
    from chancery.state.modeb_store import read_turn_config

    by_entry, by_program = {}, {}
    for row in db.execute("""
        SELECT o.provider,o.operation_id,o.selection,b.connection_id,b.binding,b.config,b.terminal_us,
               coalesce(json_extract(b.native_scope,'$[1]'),json_extract(b.binding,'$.home')) AS home
        FROM operation o JOIN turn b ON b.op=o.id
        WHERE o.business='succeeded' AND b.terminal_kind IN ('completed','native_stop')
          AND json_extract(b.attribution,'$.final')=1 AND (?1 IS NULL OR EXISTS (
            SELECT 1 FROM action p JOIN call_audit c ON c.invocation_id=coalesce(
                json_extract(p.intent,'$.invocation_id'),json_extract(p.intent,'$.legacy.invocation_id')
            )
            WHERE p.op=o.id AND p.kind='prompt' AND c.op=o.id AND c.connection_id=?1
        ))
        ORDER BY b.terminal_us DESC
    """, (connection_id,)):
        by_entry.setdefault((row["provider"], row["home"]), row["terminal_us"])
        config = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
        program = turn_program(row, config)
        if program.get("entry_id") is not None and program.get("path") is not None:
            by_program.setdefault((program["entry_id"], program["path"]), row["terminal_us"])
    return by_entry, by_program


def _modeb_read_settings(config):
    config = config or {}
    saved_settings = _modeb_inventory_settings(config)
    settings = dict.fromkeys(SETTING_COLUMNS)
    for key in ("cc_switch_consent", "consent_at"):
        settings[key] = saved_settings[key]
    settings["consent_version"] = _modeb_us(saved_settings["consent_at"]) if saved_settings["consent_at"] else 0
    versions = saved_settings["cc_switch_versions"]
    if settings["cc_switch_consent"] == "yes" and (config.get("status") or config.get("reason") or versions):
        settings.update(cc_switch_status=config.get("status"), cc_switch_reason=config.get("reason"),
                        cc_switch_observed_at=_modeb_stamp(config.get("observed_us")))
        for version in versions:
            if isinstance(version, dict):
                settings.update({f"cc_switch_{key}": value for key, value in version_observations(version).items()})
    return settings


def _modeb_read_entry(row, identity, settings):
    details = row.get("settings", {})
    cards = details.get("cc_switch") if settings["cc_switch_consent"] == "yes" else None
    if cards and cards["observed_at"] == settings["cc_switch_observed_at"] and _ambiguous_card_read(cards):
        settings.update(cc_switch_status="unknown", cc_switch_reason="ambiguous_card_identity")
    return {**identity, "source": row["source"], "observed_at": _modeb_stamp(row.get("observed_us")),
            "alias": _modeb_user_field(details, "alias"), "note": _modeb_user_field(details, "note"),
            "cc_switch": cards, "model_preferences": details.get("model_preferences")}


def _modeb_read_program(row, path, cutoff, last_success_at):
    details = row.get("settings", {})
    status = row["status"]
    observed_us = row["observed_us"] if status != "timeout" else None
    attempt_us = details.get("version_attempt_us", row["observed_us"])
    started_us = details.get("version_started_us", 0)
    timed_out = status == "timeout" or attempt_us > observed_us
    if started_us > (observed_us or 0) and status in PROBE_REASONS:
        status, observed_us = "timeout", None
    observed_at = _modeb_stamp(observed_us)
    expired = _expired(observed_at, cutoff)
    auth = AUTH_UNKNOWN | (details.get("auth") or {})
    auth["expired"] = _expired(auth["observed_at"], cutoff)
    auth["stale"] = auth["expired"] or bool(auth.get("probe_timed_out"))
    program = {"path": path, "version": details.get("version"), "probe": status, "source": row["source"],
               "observed_at": observed_at, "auth": auth, "expired": expired, "stale": expired or timed_out,
               "last_success_at": last_success_at}
    if timed_out:
        program["version_probe_timed_out"] = True
        if started_us > (observed_us or 0):
            program["started_at"] = _modeb_stamp(started_us)
    return program


def _read_modeb_inventory(db, cutoff, include_success, success_connection):
    config = read_meta(db, "inventory", MODEB_INVENTORY_CONFIG)
    settings = _modeb_read_settings(config)

    entry_success, program_success = _modeb_successful_turns(db, success_connection) if include_success else ({}, {})
    success_source = "bound_native" if success_connection is not None else "task_records"

    def success(value):
        timestamp = _modeb_stamp(value)
        return observation(timestamp or "unknown", success_source, timestamp)

    programs = defaultdict(dict)
    for _, row in _modeb_inventory_rows(db, "program"):
        details = row.get("settings", {})
        path = details.get("path")
        if not path:
            continue  # Earlier Mode B startup observations have no recoverable path.
        entry_programs = programs[row["entry_id"]]
        observed_us = details.get("version_attempt_us", row["observed_us"])
        if path in entry_programs and observed_us < entry_programs[path][0]:
            continue
        program = _modeb_read_program(row, path, cutoff, success(program_success.get((row["entry_id"], path))))
        entry_programs[path] = observed_us, program
        if row["source"] != "service_start":
            settings["last_probe_at"] = max(settings["last_probe_at"] or "", _modeb_stamp(observed_us))

    entries = []
    for _, row in _modeb_inventory_rows(db, "entry"):
        details = row.get("settings", {})
        if not all(key in details for key in ("family", "home", "role", "profile")):
            continue
        entry_id = row["entry_id"]
        saved = programs[entry_id]
        identity = {"entry_id": entry_id, **{key: details[key] for key in ("family", "home", "role", "profile")}}
        entry = _modeb_read_entry(row, identity, settings)
        entry.update(last_program_path=max(saved, key=lambda path: saved[path][0], default=None),
                     programs=[saved[path][1] for path in sorted(saved)])
        # Native Mode B binds the successful turn to its home. Only a retained
        # launch binding can additionally prove which executable ran that turn.
        if (terminal_us := entry_success.get((entry["family"], entry["home"]))) is not None:
            entry["last_success_at"] = success(terminal_us)
        entries.append(entry)
    if not entries and config is None:
        return None
    filter_inventory_notes(db, settings, entries)
    entries.sort(key=lambda entry: (entry["family"], entry["home"], entry["profile"]))
    return {"entries": entries, "settings": settings}


def read_inventory(state, *, include_success=False, success_connection=None, db=None):
    """Return the private snapshot of saved program and inventory observations."""
    cutoff = _cutoff()
    with (state.read() if db is None else nullcontext(db)) as db:
        return _read_modeb_inventory(db, cutoff, include_success, success_connection)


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
    if route.family not in ADAPTED_EXECUTORS:
        return "adapter_unavailable"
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


def public_inventory(inventory, routes, caller_family, state_root_id, *, service_programs=None, observations=None,
                     routed=None):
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
            active.append(_public_entry(entry, reason, program, identifiers))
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
        entry.setdefault("last_success_at", program["last_success_at"] if program else
                         observation("unknown", "task_records", None))
        if entry["role"] == "caller_only":
            entry["reason"] = "caller_only"
        elif not any(_program_reason(item, item["path"]) is None for item in account_programs):
            entry["reason"] = _program_reason(program, path)
    return {"scope": "inventory_only", "inventory_present": True, "entries": entries, "settings": inventory["settings"],
            "diagnostics": [message] if (message := kimi_home_diagnostic()) else []}
