"""Private Mode B inventory snapshots shared by discovery and inventory tests."""

from chancery.agents import _set_modeb_user_field, observation
from chancery.agents.probe import Probe, consent_snapshot, record_probes
from chancery.agents.routes import FAMILIES, Route
from chancery.api.modeb_info import entry_key
from chancery.common import utc_now
from chancery.state.modeb_schema import read_meta


PRIVATE_LABEL = "synthetic-private-agent-label"


def set_entry_fields(state, route, **fields):
    key = entry_key(route)
    with state.write() as tx:
        entry = read_meta(tx._db, "inventory", key)
        for name, value in fields.items():
            if name in {"alias", "note"}:
                _set_modeb_user_field(entry["settings"], name, value["value"], value["observed_at"])
            else:
                entry["settings"][name] = value
        tx.put_meta("inventory", key, entry)


def seed_inventory(state, directory, scenario):
    routes = {}
    programs = {}
    for family in FAMILIES:
        path = directory / f"program-{family}"
        routes[family] = Route(family, str(directory / f"home-{family}"),
                               "acp" if family == "dsh" else "", str(path), "fixture")
        if scenario == "mixed" or family == "claude":
            path.write_text(f"#!/bin/sh\nprintf '%s\\n' '{family} 1.2.3'\n")
            path.chmod(0o700)
            programs[family] = Probe("1.2.3", "ok", None)
    if scenario == "absent":
        return routes

    now = utc_now()
    consent_snapshot(state, "yes")
    record_probes(state, routes, programs, now, source="cli_probe")
    card = {"app_type": "dsh", "card_id": "synthetic-card-id", "name": PRIVATE_LABEL,
            "category": None, "db_is_current": True}
    set_entry_fields(state, routes["dsh"], alias=observation(PRIVATE_LABEL, "user", now),
                     cc_switch=observation([card], "cc_switch", now))
    return routes
