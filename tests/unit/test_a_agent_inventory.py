"""Candidate selection observes the actual route and the data exposure boundary."""

from contextlib import closing
from dataclasses import replace
import json

from fixtures.agents import PRIVATE_LABEL, seed_inventory

from chancery.agents import local_inventory, public_inventory, read_inventory, select_candidates
from chancery.agents.probe import Probe, record_probes
from chancery.common import dumps, utc_now
from chancery.state.generation import open_state


def test_absent_inventory_and_card_only_are_distinct(tmp_path):
    with closing(open_state(tmp_path / "state")) as state:
        routes = seed_inventory(state, tmp_path, "absent")
        assert select_candidates(read_inventory(state), routes, "unknown") is None
        routes = seed_inventory(state, tmp_path, "cards_without_program")
        inventory = read_inventory(state)
        assert local_inventory(inventory)["entries"]
        selection = select_candidates(inventory, routes, "unknown")
        assert selection["candidates"] == []
        assert selection["unavailable"]["dsh"] == "program_missing"
        assert PRIVATE_LABEL in dumps(local_inventory(inventory))
        assert PRIVATE_LABEL not in dumps(public_inventory(inventory, routes, "unknown", state.generation.state_root_id))


def test_route_and_auth_observation_choose_candidates_without_exporting_paths(tmp_path):
    with closing(open_state(tmp_path / "state")) as state:
        routes = seed_inventory(state, tmp_path, "mixed")
        kimi, dsh = routes["kimi"], routes["dsh"]
        old_dsh = replace(dsh, home=str(tmp_path / "other-dsh-home"))
        now = utc_now()
        record_probes(state, {"dsh": old_dsh}, {"dsh": Probe("1.2.3", "ok", None)}, now, source="cli_probe")
        for route, observed_at in ((kimi, now), (dsh, "2000-01-01T00:00:00.000000Z")):
            auth = {"status": "logged_out", "observed_at": observed_at, "source": "terminal"}
            record_probes(state, {route.family: route}, {route.family: Probe("1.2.3", "ok", auth)},
                          now, source="cli_probe")
        inventory = read_inventory(state)
        selected = select_candidates(inventory, routes, "codex")
        assert selected["unavailable"] == {"codex": "same_family", "kimi": "logged_out", "claude": "caller_only"}
        assert [candidate["family"] for candidate in selected["candidates"]] == ["dsh"]
        assert selected["candidates"][0]["auth"]["stale"]
        report = public_inventory(inventory, routes, "codex", state.generation.state_root_id)
        assert old_dsh.entry_id not in {entry["entry_id"] for entry in report["entries"]}
        assert str(tmp_path) not in json.dumps(report)
        assert PRIVATE_LABEL not in json.dumps(report)
