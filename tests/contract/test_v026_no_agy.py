"""Verify the release gate through the installed CLI and its MCP transport."""

from contextlib import closing
import json
from pathlib import Path
import re
import shlex
import tomllib

from chancery.state import State
from chancery.state.policy_file import INITIAL_POLICY_WITH_AGY, write_policy
from mcp_cases import accepted, db_read, refused, retired, settled
from peers.control import BINARIES
from test_v025_inventory import programs
from test_v025_setup import report as setup_report, setup
from test_v026_turn_evidence import _agy_plan
from v024_cases import KNOWN_PROVIDERS, V026_PROVIDERS, connect


DEV = {"CHANCERY_DEV_ENABLE_AGY": "1"}
REPO = Path(__file__).resolve().parents[2]
AGY_FIELD = re.compile(r'"agy"|antigravity', re.IGNORECASE)
AGY_NAME = re.compile(r"\bagy\b|antigravity", re.IGNORECASE)


def _cli_json(lab, *args, **kwargs):
    reply = lab.cli(*args, **kwargs)
    assert reply.returncode == 0, reply.stderr
    return json.loads(reply.stdout)


def _probe_sentinel(lab):
    invoked = lab.directory / "unexpected-probe"
    program = lab.directory / "disabled-program"
    program.write_text(f"#!/bin/sh\ntouch {shlex.quote(str(invoked))}\n")
    program.chmod(0o700)
    return program, invoked


def test_release_discovery_hides_agy_even_when_its_program_is_configured(lab):
    program, invoked = _probe_sentinel(lab)
    mcp = connect(lab, "--agy-binary", program, codex=True)
    discovery = mcp.request("tools/list")["result"]
    assert not AGY_FIELD.search(json.dumps(discovery))
    assert not AGY_NAME.search(mcp.greeting["instructions"])
    for tool in discovery["tools"]:
        provider = tool["inputSchema"]["properties"].get("provider")
        if provider:
            assert set(provider["enum"]) == set(KNOWN_PROVIDERS)
    for args in ({}, {"section": "installation"}, {"section": "agents"}, {"section": "policy"}):
        assert not AGY_FIELD.search(json.dumps(mcp.call("info", **args)))
    listing = mcp.call("list_delegates")
    assert not AGY_FIELD.search(json.dumps(listing))
    named = mcp.call("list_delegates", requested_name="agy")
    assert named.pop("requested") == {"name": "agy", "status": "unavailable", "reason": "provider_disabled_in_release"}
    assert named == listing
    directory = _cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    assert not AGY_FIELD.search(json.dumps(directory))
    assert mcp.close() == 0
    assert "This version does not support agy" in mcp.error_output()
    assert not invoked.exists()
    assert not lab.peers.events("agy")


def test_release_ignores_legacy_policy_preferences_and_keeps_other_rules(lab):
    policy = b"""schema = 1
[permissions.agy]
allowed = ["native"]
[routes.retained.permissions.agy]
default = "invalid"
[defaults.agy]
model = 123
[defaults.kimi]
model = "fixture-kimi"
[delegation]
allow = ["agy/retired/model/effort", "kimi"]
deny = [{provider = "agy", old_value = true}]
roles = [{scenario = "retired", prefer = ["agy"]},
         {scenario = "mixed", prefer = ["agy", "kimi"]}]
"""
    with closing(State(lab.root)):
        (lab.root / "policy.toml").write_bytes(policy)
    mcp = connect(lab, "--route-id", "retained", codex=True)
    agents = mcp.call("info", section="agents")
    default = mcp.call("info")
    view = mcp.call("info", section="policy")
    cli_view = _cli_json(lab, "policy", "show", "--state-dir", lab.root)
    for report, field in ((agents, "diagnostics"), (default, "agent_diagnostics"),
                          (view, "diagnostics"), (cli_view, "diagnostics")):
        assert any("This version does not support agy" in message for message in report.pop(field))
        assert not AGY_FIELD.search(json.dumps(report))
    assert agents["defaults"]["kimi"]["model"] == "fixture-kimi"
    assert agents["delegation"]["allow"] == [{"provider": "kimi"}]
    assert agents["delegation"]["deny"] == []
    assert len(agents["delegation"]["roles"]) == 1
    assert agents["delegation"]["roles"][0]["prefer"] == [{"provider": "kimi"}]
    assert agents["catalogs"]["codex"]["reason"] == "not_in_allowlist"
    assert mcp.close() == 0
    assert (lab.root / "policy.toml").read_bytes() == policy


def test_release_refuses_writes_to_agy_and_can_hide_existing_inventory_and_usage(lab):
    with closing(State(lab.root)):
        write_policy(lab.root, b'schema = 1\n[defaults.agy]\nmodel = "gemini-4-neon"\n')
    _cli_json(lab, "agents", "probe", "--state-dir", lab.root, "--cc-switch", "no")
    _agy_plan(lab)
    development = connect(lab, "--agy-binary", BINARIES["agy"], codex=True, env=DEV)
    assert set(development.call("info")["providers"]) == set(V026_PROVIDERS)
    assert "agy" in development.call("info", section="agents")["catalogs"]
    assert "agy" in development.call("info", section="policy")["permissions"]
    tools = development.request("tools/list")["result"]["tools"]
    dispatch = next(tool for tool in tools if tool["name"] == "dispatch")
    assert set(dispatch["inputSchema"]["properties"]["provider"]["enum"]) == set(V026_PROVIDERS)
    task = accepted(development.dispatch("agy"), "agy")["task_id"]
    settled(development, task)
    retired(lab, development, task)
    assert development.close() == 0
    seen = lab.peers.events("agy")
    assert seen
    rows = _cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json", env=DEV)["entries"]
    assert any(row["family"] == "agy" for row in rows)
    usage_args = ("usage", "report", "--state-dir", lab.root)
    usage = _cli_json(lab, *usage_args, "--provider", "agy", env=DEV)
    assert any(row["provider"] == "agy" for row in usage["records"])

    program, invoked = _probe_sentinel(lab)
    mcp = connect(lab, "--agy-binary", program, codex=True)
    assert not mcp.call("tasks")["tasks"]
    for tool, args in (
        ("dispatch", {"provider": "agy", "workspace": str(lab.workspace), "instruction": "unused", "request_key": "new"}),
        ("followup", {"task_id": task, "instruction": "unused", "request_key": "next"}),
        ("steer", {"task_id": task, "instruction": "unused", "request_key": "steer"}),
        ("respond", {"task_id": task, "request_id": "unused", "action": "decline"}),
        ("cancel", {"task_id": task}),
        ("close", {"task_id": task}),
        ("info", {"provider": "agy", "section": "agents"}),
        ("tasks", {"provider": "agy"}),
    ):
        reply = mcp.call(tool, **args)
        refused(reply, "provider_unavailable")
        assert reply["reason"] == "provider_disabled_in_release"
        assert "This version does not support agy" in reply["message"]
        assert reply["this_call_may_have_sent"] is False
    assert mcp.close() == 0
    assert lab.peers.events("agy") == seen
    assert not invoked.exists()
    assert db_read(lab, "SELECT count(*) FROM operation") == [(1,)]
    directory = _cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    assert not AGY_FIELD.search(json.dumps(directory))
    usage = _cli_json(lab, *usage_args)
    assert not AGY_FIELD.search(json.dumps(usage))
    assert usage["totals"]["total_tokens"] is None


def test_release_setup_preview_write_and_user_text_have_no_agy(lab, programs):
    previews = []
    for flags in (("--dry-run",), (), ("--dry-run",)):
        result = setup(lab, programs, "--cc-switch", "no", *flags)
        assert result.returncode == 0, result.stderr
        report = setup_report(result)
        assert not AGY_FIELD.search(json.dumps(report))
        if flags:
            previews.append(report["permission_preflight"])
    assert [view["status"] for view in previews] == ["planned", "observed"]
    assert all("diagnostics" not in view for view in previews)
    permissions = tomllib.loads((lab.root / "policy.toml").read_text())["permissions"]
    assert set(permissions) == set(KNOWN_PROVIDERS)
    for arguments in (("guide",), ("guide", "--format", "skill"), ("serve", "--help"),
                      ("usage", "report", "--help")):
        result = lab.cli(*arguments)
        assert result.returncode == 0
        assert not AGY_NAME.search(result.stdout)
        assert "CHANCERY_DEV_ENABLE_AGY" not in result.stdout
    skill = REPO / ".agents/skills/agent-chancery"
    for path in [*skill.rglob("*.md"), REPO / "docs/usage.md", REPO / "docs/agent-setup.md"]:
        contents = path.read_text(encoding="utf-8")
        assert not AGY_NAME.search(contents), path.name
        assert "CHANCERY_DEV_ENABLE_AGY" not in contents, path.name


def test_development_switch_keeps_original_initial_policy(lab):
    mcp = connect(lab, env=DEV)
    policy = mcp.call("info", section="policy")
    assert (lab.root / "policy.toml").read_bytes() == INITIAL_POLICY_WITH_AGY
    assert policy["permissions"]["agy"]["default"] == "native"
    assert "diagnostics" not in policy
    assert mcp.close() == 0


def test_package_description_lists_release_providers():
    description = tomllib.loads((REPO / "pyproject.toml").read_text())["project"]["description"]
    assert all(provider in description for provider in ("Kimi Code", "DeepSeek Harness", "Codex"))
    assert not AGY_NAME.search(description)
