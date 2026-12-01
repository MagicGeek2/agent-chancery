"""Local, explicit inventory operations."""

from contextlib import closing
from itertools import zip_longest
from pathlib import Path
from time import monotonic

from chancery.common import dumps, is_utf8, utc_now
from chancery.features import agy_enabled
from chancery.state import State
from chancery.state.classify import classify_root
from chancery.state.write_batches import HOLD_SECONDS

from . import local_inventory, mark_alias_stale, observation, read_inventory
from .cc_switch import VERSION_FIELDS
from .notes import note_identifiers, private_note_kind, stored_labels
from .probe import _consent, refresh_inventory
from .project import ProjectError, routes_from_project
from .routes import FAMILIES, resolve_routes


ROUTE_OPTIONS = tuple(f"{family}_binary" for family in FAMILIES) + ("codex_home", "dsh_home", "codex_queue_binary")
NOTE_HELP = "Notes appear in the MCP handshake and caller-visible info. Omit private card names, accounts and credentials."
INVENTORY_GENERATIONS = {"v0.2.5", "v0.2.6"}


def _probe(args):
    overrides = {key: getattr(args, key) for key in ROUTE_OPTIONS if getattr(args, key) is not None}
    if args.project is not None:
        if overrides:
            raise ProjectError("Choose a project configuration or explicit program and home options")
        routes, env = routes_from_project(Path(args.project).expanduser().resolve(), args.client)
    else:
        if args.client is not None:
            raise ProjectError("--client selects a configuration only with --project")
        routes, env = resolve_routes(overrides, source="service_config" if overrides else "cli_env"), None
    with closing(State(args.state_dir)) as state:
        probes, _ = refresh_inventory(state, routes, choice=args.cc_switch, source="cli_probe", env=env)
        report = local_inventory(read_inventory(state, include_success=True), include_agy=agy_enabled())
        if timeouts := [family for family, probe in probes.items() if probe.timed_out]:
            report["probe_timeouts"] = timeouts
        if timeouts := [family for family, probe in probes.items() if probe.auth_timed_out]:
            report["auth_probe_timeouts"] = timeouts
        print(dumps(report))


def _list(args):
    classification = classify_root(args.state_dir)
    if classification.kind == "abnormal":
        raise ProjectError(classification.reason)
    inventory = None
    if classification.kind in INVENTORY_GENERATIONS:
        with closing(State(classification.root, allow_upgrade=False)) as state:
            inventory = read_inventory(state, include_success=True)
    report = local_inventory(inventory, include_agy=agy_enabled())
    if args.json:
        print(dumps(report))
        return
    if inventory is None:
        print("No inventory. Run chancery agents probe or chancery setup.")
        return
    versions = [f"{key}={report['settings'][f'cc_switch_{key}']}" for key in VERSION_FIELDS
                if f"cc_switch_{key}" in report["settings"]]
    if versions:
        print("CC Switch: " + " · ".join(versions))
    for entry in report["entries"]:
        profile = f" ({entry['profile']})" if entry["profile"] else ""
        print(f"{entry['family']}{profile} {entry['entry_id']} · {entry['home']}")
        if alias := entry["alias"]:
            mark = " (confirmation needed)" if alias["stale"] else ""
            print(f"  Alias: {alias['value']}{mark}")
        if note := entry["note"]:
            print(f"  Note: {note['value']}")
        elif kind := entry.get("note_omitted_reason"):
            print(f"  Note withheld from MCP: contains a private {kind}")
        for program in entry["programs"]:
            version = program["version"] or "unknown version"
            auth = program["auth"]
            probe = {"timeout": "", "version_failed": " · version probe failed"}.get(
                program["probe"], f" · {program['probe']}",
            )
            version_expired = " (observation expired)" if program["expired"] else ""
            version_timeout = " (version probe timed out)" if program.get("version_probe_timed_out") else ""
            auth_expired = " (observation expired)" if auth["expired"] else ""
            auth_timeout = " (auth probe timed out)" if auth.get("probe_timed_out") else ""
            print(f"  {program['path']} · {version}{probe}{version_expired}{version_timeout}"
                  f" · {auth['status']}{auth_expired}{auth_timeout}")
        if not entry["programs"] and entry.get("reason") == "probe_pending":
            print("  Program probe pending")
        if cards := entry["cc_switch"]:
            if isinstance(cards["value"], list):
                for card in cards["value"]:
                    current = " (DB current)" if card["db_is_current"] else ""
                    print(f"  CC Switch: {card['name']}{current}")
            elif cards["value"] == "unknown":
                print("  CC Switch: unknown")
    for diagnostic in report["diagnostics"]:
        print(diagnostic)


def _note_sources(db, cards_allowed):
    entries = db.execute("""
        SELECT home,alias_json,CASE WHEN ? THEN cards_json END AS cards_json
        FROM v025_agent_entry ORDER BY entry_id
        """, (cards_allowed,))
    paths = db.execute("SELECT path FROM v025_program_observation ORDER BY entry_id,path")
    return entries, paths


def _check_note(db, value, cards_allowed):
    rows, programs = (tuple(rows) for rows in _note_sources(db, cards_allowed))
    entries = ({"home": row["home"], **stored_labels(row, cards_allowed=cards_allowed)} for row in rows)
    paths = dict.fromkeys(row[0] for row in programs)
    if kind := private_note_kind(value, note_identifiers(entries, paths)):
        raise ProjectError(f"An agent note contains a private {kind}. Remove it and try again.")
    return rows, programs


def _same_note_sources(db, sources, cards_allowed):
    # Other writers can advance data_version without changing the inventory.
    # Compare its inputs directly, with a short deadline, before retrying a scan.
    deadline = monotonic() + HOLD_SECONDS
    for prepared, current in zip(sources, _note_sources(db, cards_allowed)):
        for before, now in zip_longest(prepared, current):
            if before != now or monotonic() >= deadline:
                return False
    return True


def _require_entry(db, entry_id):
    if db.execute("SELECT 1 FROM v025_agent_entry WHERE entry_id=?", (entry_id,)).fetchone() is None:
        raise ProjectError("Unknown inventory entry")


def _database_revision(db):
    return db.execute("PRAGMA data_version").fetchone()[0]


def _set_note(state, entry_id, text):
    deadline = monotonic() + state._timeout
    while True:
        with state.read() as snapshot:
            # Compare revisions on the same connection, outside its WAL snapshot.
            snapshot.commit()
            revision = _database_revision(snapshot)
            snapshot.execute("BEGIN")
            _require_entry(snapshot, entry_id)
            consent = _consent(snapshot)
            cards_allowed = consent[0] == "yes"
            sources = _check_note(snapshot, text, cards_allowed)
            snapshot.commit()
            with state.write(timeout=max(0, deadline - monotonic())) as db:
                if _consent(db) == consent and (_database_revision(snapshot) == revision
                                                or _same_note_sources(db, sources, cards_allowed)):
                    _require_entry(db, entry_id)
                    db.execute("UPDATE v025_agent_entry SET note_json=? WHERE entry_id=?",
                               (dumps(observation(text, "user", utc_now())), entry_id))
                    return
        if monotonic() >= deadline:
            raise ProjectError("The inventory changed during note validation. Retry the update.")


def _user_field(args):
    field = args.agent_command
    if args.set is not None and (not args.set.strip() or not is_utf8(args.set)):
        raise ProjectError("Use nonempty UTF-8 text or --clear")
    if field == "note" and args.set is not None and len(args.set) > 200:
        raise ProjectError("An agent note can contain at most 200 characters")
    classification = classify_root(args.state_dir)
    if classification.kind not in INVENTORY_GENERATIONS:
        raise ProjectError("Build an inventory before editing its user fields")
    with closing(State(classification.root, allow_upgrade=False)) as state:
        if field == "note" and args.set is not None:
            _set_note(state, args.entry, args.set)
        else:
            with state.write() as db:
                _require_entry(db, args.entry)
                if getattr(args, "stale", False):
                    mark_alias_stale(db, args.entry)
                else:
                    value = None
                    if args.set is not None:
                        now = utc_now()
                        value = dumps({**observation(args.set, "user", now), "confirmed_at": now, "stale": False})
                    column = "alias_json" if field == "alias" else "note_json"
                    db.execute(f"UPDATE v025_agent_entry SET {column}=? WHERE entry_id=?", (value, args.entry))
    print(dumps({"entry_id": args.entry, "field": field, "status": "updated"}))


def register(subparsers):
    agents = subparsers.add_parser("agents", help="probe and inspect the local agent inventory")
    commands = agents.add_subparsers(dest="agent_command", required=True)
    probe = commands.add_parser("probe")
    probe.add_argument("--state-dir", required=True)
    probe.add_argument("--project")
    probe.add_argument("--client", choices=("claude", "codex"))
    probe.add_argument("--cc-switch", choices=("yes", "no"))
    for name in ROUTE_OPTIONS:
        probe.add_argument("--" + name.replace("_", "-"))
    probe.set_defaults(handler=_probe)

    listing = commands.add_parser("list")
    listing.add_argument("--state-dir", required=True)
    listing.add_argument("--json", action="store_true")
    listing.set_defaults(handler=_list)

    for field in ("alias", "note"):
        command = commands.add_parser(field, **({"help": NOTE_HELP, "description": NOTE_HELP} if field == "note" else {}))
        command.add_argument("--state-dir", required=True)
        command.add_argument("--entry", required=True)
        action = command.add_mutually_exclusive_group(required=True)
        action.add_argument("--set")
        action.add_argument("--clear", action="store_true")
        if field == "alias":
            action.add_argument("--stale", action="store_true")
        command.set_defaults(handler=_user_field)
