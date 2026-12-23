"""Local, explicit inventory operations."""

from contextlib import closing
from pathlib import Path
from urllib.parse import quote

from chancery.common import dumps, is_utf8, utc_now
from chancery.state.classify import MODEB_FORMAT, classify_root, classify_snapshot
from chancery.state.generation import open_state
from chancery.state.modeb_schema import read_meta
from chancery.state.readonly import read_snapshot

from . import (
    MODEB_INVENTORY_CONFIG, _modeb_inventory_settings, _modeb_user_field,
    _set_modeb_user_field, local_inventory, read_inventory,
)
from .cc_switch import VERSION_FIELDS
from .notes import live_note_labels, note_identifiers, private_note_kind
from .probe import refresh_inventory
from .project import ProjectError, routes_from_project
from .routes import FAMILIES, resolve_routes


ROUTE_OPTIONS = tuple(f"{family}_binary" for family in (*FAMILIES, "agy")) + (
    "codex_home", "dsh_home", "grok_home", "codex_queue_binary",
)
NOTE_HELP = "Notes appear in the MCP handshake and caller-visible info. Omit private card names, accounts and credentials."


def _probe(args):
    overrides = {key: getattr(args, key) for key in ROUTE_OPTIONS if getattr(args, key) is not None}
    if args.project is not None:
        if overrides:
            raise ProjectError("Choose a project configuration or explicit program and home options")
        routes, env = routes_from_project(Path(args.project).expanduser().resolve(), args.client)
    else:
        if args.client is not None:
            raise ProjectError("--client selects a configuration only with --project")
        routes, env = resolve_routes(overrides, source="service_config" if overrides else "cli_env", include_agy=True), None
    with closing(open_state(args.state_dir)) as state:
        probes, _ = refresh_inventory(state, routes, choice=args.cc_switch, source="cli_probe", env=env)
        report = local_inventory(read_inventory(state, include_success=True), include_agy=True)
        if timeouts := [family for family, probe in probes.items() if probe.timed_out]:
            report["probe_timeouts"] = timeouts
        if timeouts := [family for family, probe in probes.items() if probe.auth_timed_out]:
            report["auth_probe_timeouts"] = timeouts
        print(dumps(report))


def _list(args):
    classification = classify_root(args.state_dir)
    if classification.reason:
        raise ProjectError(classification.reason)
    inventory = None
    if classification.kind == MODEB_FORMAT:
        inventory = read_snapshot(classification.root, _read_modeb_list, private=True, require_wal=True)
    report = local_inventory(inventory, include_agy=True)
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
                    label = card.get("card_short_id") or card.get("name") or "unknown"
                    print(f"  CC Switch: {label}{current}")
            elif cards["value"] == "unknown":
                print("  CC Switch: unknown")
    for diagnostic in report["diagnostics"]:
        print(diagnostic)


def _read_modeb_list(db):
    if classify_snapshot(db)["kind"] != MODEB_FORMAT:
        raise ProjectError("State generation changed during inventory inspection. Retry the read.")
    return read_inventory(None, db=db, include_success=True)


def _check_note_value(value, entries, paths, *, private_cards=()):
    if kind := private_note_kind(value, note_identifiers(entries, paths, private_cards=private_cards)):
        raise ProjectError(f"An agent note contains a private {kind}. Remove it and try again.")


def _note_revision(db):
    """Compare only note dependencies under the writer lock, without spawning a live reader."""
    from .provider_bindings import cc_switch_stamps

    config = read_meta(db, "inventory", MODEB_INVENTORY_CONFIG)
    stamps = None
    if _modeb_inventory_settings(config)["cc_switch_consent"] in ("yes", True):
        try:
            stamps = cc_switch_stamps(Path.home() / ".cc-switch" / "cc-switch.db")
        except OSError as exc:
            raise ProjectError("cc_switch_labels_unverifiable: Cannot verify private CC Switch labels.") from exc
    rows = tuple(db.execute("""
        SELECT k,value FROM state_meta
        WHERE ns='inventory' AND (k GLOB 'entry/*' OR k GLOB 'program/*') ORDER BY k
    """))
    return config, stamps, rows


def _modeb_note_inputs(db):
    config = _modeb_inventory_settings(read_meta(db, "inventory", MODEB_INVENTORY_CONFIG))
    entries = tuple(map(tuple, db.execute("""
        SELECT json_extract(value,'$.settings.home'),json_extract(value,'$.settings.alias')
        FROM state_meta WHERE ns='inventory' AND k GLOB 'entry/*' ORDER BY k
    """)))
    paths = tuple(row[0] for row in db.execute("""
        SELECT json_extract(value,'$.settings.path')
        FROM state_meta WHERE ns='inventory' AND k GLOB 'program/*' ORDER BY k
    """))
    cards = []
    if config["cc_switch_consent"] in ("yes", True):
        for name, card_id in db.execute("""
            SELECT json_extract(c.value,'$.name'),json_extract(c.value,'$.card_id')
            FROM state_meta e JOIN json_each(e.value,'$.settings.cc_switch.value') c ON c.type='object'
            WHERE e.ns='inventory' AND e.k GLOB 'entry/*' ORDER BY e.k,c.key
        """):
            if name or card_id:
                cards.append((name, card_id))
        live = live_note_labels(db)
        if live is None:
            raise ProjectError("cc_switch_labels_unverifiable: Retry when CC Switch labels are readable.")
        cards.extend(live)
    return entries, paths, tuple(cards)


def _check_modeb_note(value, inputs):
    entries, paths, cards = inputs
    labels = [{"home": home, "alias": {"value": alias} if alias else None, "cc_switch": None}
              for home, alias in entries]
    _check_note_value(value, labels, paths, private_cards=cards)


def _set_modeb_field(state, args):
    key = "entry/" + quote(args.entry, safe="-._~")
    field, value = args.agent_command, args.set
    validate_note = field == "note" and value is not None
    try:
        for _ in range(3):
            inputs = None
            if validate_note:
                with state.read() as db:
                    if read_meta(db, "inventory", key) is None:
                        raise ProjectError("Unknown inventory entry")
                    revision = _note_revision(db)
                    inputs = _modeb_note_inputs(db)
                _check_modeb_note(value, inputs)
            with state.write(notify=False) as tx:
                entry = read_meta(tx._db, "inventory", key)
                if not entry or not (settings := entry.get("settings")):
                    raise ProjectError("Unknown inventory entry")
                if validate_note and revision != _note_revision(tx._db):
                    continue
                if getattr(args, "stale", False):
                    if alias := _modeb_user_field(settings, "alias"):
                        _set_modeb_user_field(settings, "alias", alias["value"], alias["observed_at"], stale=True)
                else:
                    _set_modeb_user_field(settings, field, value, utc_now())
                tx.put_meta("inventory", key, entry)
                return
    except ValueError as exc:
        raise ProjectError("Invalid inventory entry or update") from exc
    raise ProjectError("Inventory labels changed repeatedly while saving the note. Retry the update.")


def _user_field(args):
    field = args.agent_command
    if args.set is not None and (not args.set.strip() or not is_utf8(args.set)):
        raise ProjectError("Use nonempty UTF-8 text or --clear")
    if field == "note" and args.set is not None and len(args.set) > 200:
        raise ProjectError("An agent note can contain at most 200 characters")
    classification = classify_root(args.state_dir)
    if classification.kind != MODEB_FORMAT:
        raise ProjectError(classification.reason or "Build an inventory before editing its user fields")
    with closing(open_state(classification.root)) as state:
        _set_modeb_field(state, args)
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
