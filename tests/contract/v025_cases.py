"""Helpers for the v0.2.5 public contracts."""

import json
from pathlib import Path


def discover(mcp, name, *, parameter=None, section=None):
    result = mcp.request("tools/list")["result"]
    tools = {tool["name"]: tool for tool in result["tools"]}
    assert name in tools, f"missing v0.2.5 MCP tool {name}"
    tool = tools[name]
    if parameter is not None:
        assert parameter in tool["inputSchema"]["properties"], f"{name} lacks {parameter}"
    if section is not None:
        assert section in tool["inputSchema"]["properties"]["section"]["enum"], f"{name} lacks section {section}"
    return tool


def cli_ok(lab, *args, timeout=25, env=None):
    run = lab.cli(*args, timeout=timeout, env=env)
    assert run.returncode == 0, f"chancery {' '.join(map(str, args[:2]))} failed: {run.stderr or run.stdout}"
    return run


def cli_json(lab, *args, timeout=25, env=None):
    run = cli_ok(lab, *args, timeout=timeout, env=env)
    # Setup adds a Chinese summary after its JSON result.
    output, _ = json.JSONDecoder().raw_decode(run.stdout.lstrip())
    return output


def packaged_skill():
    root = Path(__file__).resolve().parents[2]
    return root / "resources/skills/agent-chancery/SKILL.md"
