from contextlib import closing
from importlib.util import find_spec
import sys

import pytest

if find_spec("chancery.agents") is None:
    pytest.skip("requires the agent inventory implementation", allow_module_level=True)

from chancery.agents import observation
from chancery.agents.probe import Probe, record_probes
from chancery.agents.routes import Route
from chancery.common import dumps, utc_now
from chancery.state.generation import open_state
from conftest import Mcp
from fixtures.agents import PRIVATE_LABEL, seed_inventory, set_entry_fields
from mcp_cases import refused


SERVE_SEEDED = """
from contextlib import closing
import json
import sys

from chancery.agents.routes import resolve_routes
from chancery.api.source import SourceIdentity
from chancery.api.stdio import Server
from chancery.state.generation import open_state
from chancery.tasks.modeb import ModeBTaskService

settings = json.loads(sys.argv[2])
settings["agent_routes"] = resolve_routes(settings, include_agy=True)
with closing(open_state(sys.argv[1])) as state:
    raise SystemExit(Server(state, ModeBTaskService(state, settings), settings, SourceIdentity()).run())
"""


def start(lab, routes, client):
    # Exercise MCP and the persisted inventory without timing a Provider probe.
    settings = {f"{family}_binary": route.path for family, route in routes.items()}
    settings.update(dsh_home=routes["dsh"].home, codex_desktop_notify=False, claude_hook_wake=False)
    env = {
        "CODEX_HOME": routes["codex"].home,
        "KIMI_CODE_HOME": routes["kimi"].home,
        "CLAUDE_CONFIG_DIR": routes["claude"].home,
    }
    stderr = lab.directory / f"discovery-{len(lab.processes)}.stderr"
    with stderr.open("wb") as stream:
        process = lab.start(sys.executable, "-c", SERVE_SEEDED, str(lab.root), dumps(settings),
                            env=env, stderr=stream)
    mcp = Mcp(process, stderr, lab.workspace)
    mcp.start({"name": client, "version": "fixture"}, "2024-11-05")
    return mcp


def test_routed_greeting_is_fixed_while_candidate_queries_are_current(lab):
    with closing(open_state(lab.root)) as state:
        routes = seed_inventory(state, lab.directory, "mixed")
        now = utc_now()
        codex = routes["codex"]
        other = Route("codex", str(lab.directory / "unused-home"), "", codex.path, "fixture")
        record_probes(state, {"codex": other}, {"codex": Probe("1.2.3", "ok", None)}, now, source="cli_probe")
        set_entry_fields(state, other, note=observation("unrouted-note", "user", now))

    codex_mcp = start(lab, routes, "codex-mcp-client")
    opening = codex_mcp.greeting["instructions"]
    rules, block, _ = opening.split("\n\n")
    assert "list_delegates" in rules
    assert "Kimi Code（kimi）" in block and "DeepSeek Harness（dsh）" in block
    assert "Codex（codex）" not in block
    assert PRIVATE_LABEL not in opening and "unrouted-note" not in opening

    (lab.directory / "program-dsh").chmod(0o600)
    codex_info = codex_mcp.call("info")
    assert [item["family"] for item in codex_info["candidates"]] == ["kimi"]
    repeat = codex_mcp.request("initialize", {"clientInfo": {"name": "claude-code"}}, rpc_id=901)
    assert repeat["result"]["instructions"] == opening
    args = {"workspace": str(lab.workspace), "instruction": "fixture", "request_key": "fixture"}
    repeated = codex_mcp.call("dispatch", provider="codex", **args)
    refused(repeated, "same_provider_delegation")
    assert repeated["unavailable_reason"] == "same_family"
    assert repeated["candidates"] == codex_info["candidates"]
    invalid = codex_mcp.call("dispatch", provider="not-a-provider", **args)
    refused(invalid, "invalid_params")
    assert invalid["field"] == "provider" and invalid["reason"] == "invalid_choice"
    assert invalid["unavailable_reason"] == "unknown_provider"
    assert invalid["candidates"] == codex_info["candidates"]
    only_caller = codex_mcp.call("dispatch", provider="claude", **args)
    refused(only_caller, "invalid_params")
    assert only_caller["unavailable_reason"] == "caller_only"
    failed_program = codex_mcp.call("dispatch", provider="dsh", **args)
    refused(failed_program, "provider_unavailable")
    assert failed_program["reason"] == failed_program["unavailable_reason"] == "not_executable"
    assert failed_program["candidates"] == codex_info["candidates"]
    assert codex_mcp.call("tasks")["tasks"] == []

    claude_mcp = start(lab, routes, "claude-code")
    new_opening = claude_mcp.greeting["instructions"]
    assert "Codex（codex）" in new_opening and new_opening.count("Codex（codex）") == 1
    assert "DeepSeek Harness（dsh）" not in new_opening and "chancery setup" in new_opening
    inventory = claude_mcp.call("info", section="agents")
    assert sum(entry["family"] == "codex" for entry in inventory["entries"]) == 1
    assert "unrouted-note" not in str(inventory)

    with open_state(lab.root) as state:
        auth = {"status": "logged_out", "source": "terminal", "observed_at": utc_now()}
        record_probes(state, {"codex": codex}, {"codex": Probe("1.2.3", "ok", auth)},
                      utc_now(), source="cli_probe")
    signed_out = claude_mcp.call("info")
    assert signed_out["unavailable"]["codex"] == "logged_out"
    assert [item["family"] for item in signed_out["candidates"]] == ["kimi"]
    assert claude_mcp.call("tasks")["tasks"] == []


def test_version_observations_without_usable_programs_report_no_default_candidates(lab):
    with closing(open_state(lab.root)) as state:
        routes = seed_inventory(state, lab.directory, "absent")
        now = utc_now()
        record_probes(state, {"codex": routes["codex"]}, {"codex": Probe("1.2.3", "ok", None)},
                      now, source="service_start")
    for name in ("codex-mcp-client", "unknown-caller"):
        mcp = start(lab, routes, name)
        assert "当前没有省参候选" in mcp.greeting["instructions"]
        assert mcp.call("info")["candidates"] == []
