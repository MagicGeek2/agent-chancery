"""Private inventory snapshots shared by the v0.2.5 contract scenarios."""

from chancery.agents import observation, put_entry, put_program
from chancery.agents.routes import FAMILIES, Route
from chancery.common import dumps, utc_now


PRIVATE_LABEL = "synthetic-private-agent-label"


def seed_inventory(state, directory, scenario):
    routes = {}
    for family in FAMILIES:
        path = directory / f"program-{family}"
        routes[family] = Route(family, str(directory / f"home-{family}"),
                               "acp" if family == "dsh" else "", str(path), "fixture")
        if scenario == "mixed" or family == "claude":
            path.touch()
            path.chmod(0o700)
    if scenario == "absent":
        return routes

    now = utc_now()
    with state.write() as db:
        db.execute("UPDATE v025_settings SET inventory_created_at=?,last_probe_at=?,cc_switch_consent='yes'",
                   (now, now))
        for family, route in routes.items():
            put_entry(db, route, now)
            if scenario == "mixed" or family == "claude":
                put_program(db, route, "1.2.3", "ok", "cli_probe", now)
        dsh = routes["dsh"]
        card = {"app_type": "dsh", "card_id": "synthetic-card-id", "name": PRIVATE_LABEL,
                "category": None, "db_is_current": True}
        db.execute(
            "UPDATE v025_agent_entry SET alias_json=?,cards_json=? WHERE entry_id=?",
            (dumps({**observation(PRIVATE_LABEL, "user", now), "stale": False}),
             dumps(observation([card], "cc_switch", now)), dsh.entry_id),
        )
    return routes
