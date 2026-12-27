"""Run the agy probes against controlled programs with no account access."""

from contextlib import closing
from copy import deepcopy
from dataclasses import replace
import json
import os
from pathlib import Path
import signal
import sys
from textwrap import dedent
from time import monotonic, sleep

import pytest

from chancery.agents import probe
from chancery.agents.routes import Route
from chancery.common import utc_now
from chancery.native.process import process_group_absent
from chancery.state.generation import open_state as State

TESTS = Path(__file__).resolve().parents[1]
AGY = TESTS / "peers/agy"
SESSION = json.loads((TESTS / "fixtures/native/v026-acp/agy-v027-session.json").read_text())


def _program(path, body):
    path.write_text(f"#!{sys.executable}\n" + dedent(body), encoding="utf-8")
    path.chmod(0o700)
    return path


def _auth_steps(result, *, closes=False, stderr=True):
    steps = [{"stderr": "You are not logged into Antigravity\n"}] if stderr else []
    steps += [
        {"recv": {"method": "initialize", "params": {"protocolVersion": 1}}, "capture_id": "init"},
        {"send": {"result": {key: SESSION[key] for key in ("protocolVersion", "agentCapabilities")}}, "reply_to": "init"},
        {"recv": {"method": "session/new", "params": {"mcpServers": []}}, "capture_id": "session"},
        {"send": result, "reply_to": "session"},
    ]
    if closes:
        steps += [
            {"recv": {"method": "session/close", "params": {"sessionId": SESSION["sessionId"]}}, "capture_id": "close"},
            {"send": {"result": {}}, "reply_to": "close"},
        ]
    return steps


@pytest.mark.parametrize("transient_proxy", (False, True))
def test_agy_models_parses_first_tab_and_does_not_publish_stderr(tmp_path, transient_proxy):
    binary = _program(tmp_path / "agy", f"""
        import os
        import sys
        assert sys.argv[1:] == ["models"]
        assert all(key not in os.environ for key in (
            "AGY_CLI_HOST_MARKER", "ANTIGRAVITY_CONVERSATION_ID", "CLAUDE_TEST", "ANTHROPIC_TEST",
        ))
        assert os.environ["GEMINI_API_KEY"] == "fixture-key"
        assert os.environ["GOOGLE_GEMINI_BASE_URL"] == "https://fixture.invalid"
        if {transient_proxy!r}:
            assert "SSL_CERT_FILE" not in os.environ
            assert "HTTP_PROXY" not in os.environ and "HTTPS_PROXY" not in os.environ
        else:
            assert os.environ["HTTPS_PROXY"] == "http://127.0.0.1:8080"
        assert os.environ["NO_PROXY"] == "localhost"
        print("diagnostic only")
        print(" \t missing ID")
        print("missing-label\t  ")
        print("  combo-A\tDisplay name\tmore detail ")
        print("combo-A\tDisplay name\tmore detail")
        print("combo-A\tDifferent display name")
        print("combo-B\tAnother Model (Low)")
        print("noise\tSHOULD_NOT_APPEAR", file=sys.stderr)
    """)
    env = {
        "AGY_CLI_HOST_MARKER": "test", "ANTIGRAVITY_CONVERSATION_ID": "test",
        "CLAUDE_TEST": "test", "ANTHROPIC_TEST": "test",
        "GEMINI_API_KEY": "fixture-key", "GOOGLE_GEMINI_BASE_URL": "https://fixture.invalid",
        "HTTPS_PROXY": "http://127.0.0.1:8080", "NO_PROXY": "localhost",
    }
    if transient_proxy:
        env.update(SSL_CERT_FILE=str(tmp_path / "proxy_cert_fixture.pem"),
                   HTTP_PROXY="http://127.0.0.1:53221", HTTPS_PROXY="http://127.0.0.1:53221")
    result = probe.probe_agy_models(binary, env=env)
    assert result["source"] == "agy_models_cli" and result["observed_at"]
    assert result["status"] == "observed"
    assert result["items"] == [
        {"combination_id": "combo-A", "display_name": "Display name\tmore detail", "conflicting_names": True},
        {"combination_id": "combo-B", "display_name": "Another Model (Low)"},
    ]
    assert "conflicting_combination_names" in result["limitations"]
    assert env["AGY_CLI_HOST_MARKER"] == "test"


@pytest.mark.parametrize(("reply", "status"), [
    ({"result": {**SESSION, "_meta": {"test": "private-value"}}}, "authenticated"),
    ({"error": {"code": -32000, "message": "Authentication required"}}, "auth_required"),
    ({"error": {"code": -32000, "message": "Native startup failed"}}, "error"),
])
def test_agy_auth_only_counts_matching_session_new(lab, reply, status):
    lab.peers.plan("agy", _auth_steps(reply, closes=status == "authenticated"))
    result = probe.probe_agy_auth(AGY, env=lab.env, cwd=lab.workspace)
    assert result["status"] == status
    expected = ["initialize", "session/new"] + (["session/close"] if status == "authenticated" else [])
    assert [row["method"] for row in lab.peers.received("agy")] == expected
    if status == "authenticated":
        assert set(result["menu"]) == {"models", "configOptions"}
        assert "private-value" not in json.dumps(result)
        assert result["menu"]["models"] == SESSION["models"]
    else:
        assert "menu" not in result


def test_agy_probe_timeout_terminates_pipe_holders_after_the_parent_exits(tmp_path):
    ids = tmp_path / "pids"
    binary = _program(tmp_path / "agy", f"""
        import os
        from pathlib import Path
        import sys
        from time import sleep
        sys.stdin.readline()
        if os.fork() == 0:
            sleep(30)
        else:
            Path({str(ids)!r}).write_text(str(os.getpid()))
        os._exit(0)
    """)
    try:
        result = probe.probe_agy_auth(binary, cwd=tmp_path, timeout=3)
        assert result["status"] == "timeout" and "limitation" not in result
        group = int(ids.read_text())
        deadline = monotonic() + 2
        while not process_group_absent(group) and monotonic() < deadline:
            sleep(0.02)
        assert process_group_absent(group)
    finally:
        if ids.exists() and not process_group_absent(group := int(ids.read_text())):
            try:
                os.killpg(group, signal.SIGKILL)
            except ProcessLookupError:
                pass


def test_agy_explicit_probe_reuses_a_recent_original_observation(lab, enable_agy, monkeypatch):
    route = Route("agy", lab.env["HOME"], "acp", str(AGY), "fixture")
    routes = {"agy": route}
    for mode in ("service_start", "dry_run", "setup"):
        _, programs, _ = probe.gather(routes, env=lab.env, mode=mode)
        assert programs["agy"].auth is None
        assert programs["agy"].version == "1.5.23"
    assert lab.peers.received("agy") == []

    with closing(State(lab.root)) as state:
        check = probe.probe_agy_auth

        def outside_write(*args, **kwargs):
            with state.write(timeout=0):
                pass
            return check(*args, **kwargs)

        monkeypatch.setattr(probe, "probe_agy_auth", outside_write)
        lab.peers.plan("agy", _auth_steps({"result": SESSION}, closes=True))
        first, _ = probe.refresh_inventory(state, routes, choice=None, source="cli_probe", env=lab.env)
        second, _ = probe.refresh_inventory(state, routes, choice=None, source="cli_probe", env=lab.env)
        assert first["agy"].auth["status"] == "authenticated"
        assert second["agy"].auth == first["agy"].auth
        assert lab.peers.received("agy", connection=2) == []
        monkeypatch.setattr(probe, "AGY_AUTH_TTL_SECONDS", 0)
        lab.peers.plan("agy", _auth_steps({"error": {"code": -32000, "message": "Authentication required"}}),
                       connection=2)
        renewed, _ = probe.refresh_inventory(state, routes, choice=None, source="agy_refresh", env=lab.env)
        assert renewed["agy"].auth["status"] == "auth_required"


def test_agy_catalog_mapping_requires_both_menus_and_a_unique_family_effort(lab):
    lab.peers.plan("agy", _auth_steps({"result": SESSION}, closes=True))
    auth = probe.probe_agy_auth(AGY, env=lab.env, cwd=lab.workspace)
    cli = probe.probe_agy_models(AGY, env=lab.env)
    assert all("combination_dispatch" not in item for item in cli["items"])
    matched = probe.match_agy_catalog(cli, auth)
    low, high, hydrogen = matched["items"]
    assert low["dispatch"] == {"provider": "agy", "model": "gemini-4-neon", "reasoning_effort": "low"}
    assert high["combination_dispatch"] == {"provider": "agy", "model": "gemini-4-neon-high"}
    assert hydrogen["dispatch"] == {"provider": "agy", "model": "gemini-4-hydrogen", "reasoning_effort": "low"}
    assert matched["acp_observed_at"] == auth["observed_at"]

    mismatch = deepcopy(cli)
    mismatch["items"][0]["display_name"] = "Different (Low)"
    assert "combination_dispatch" not in probe.match_agy_catalog(mismatch, auth)["items"][0]
    duplicate = {"modelId": "opaque-neon-high", "name": high["display_name"]}
    cli["items"].append({"combination_id": duplicate["modelId"], "display_name": duplicate["name"]})
    auth["menu"]["models"]["availableModels"].append(duplicate)
    assert [item["combination_id"] for item in probe.match_agy_catalog(cli, auth)["items"]
            if "combination_dispatch" in item] == ["gemini-4-neon-low", "gemini-4-hydrogen-low"]


def test_agy_real_twenty_item_menu_maps_only_ids_with_a_unique_effort():
    # CLI items and ACP config option values from the v0.2.7 acceptance trace.
    listing = """gemini-4-neon-high|Gemini 4 Neon (High)
gemini-4-neon-xhigh|Gemini 4 Neon (XHigh)
gemini-4-neon-medium|Gemini 4 Neon (Medium)
gemini-4-neon-low|Gemini 4 Neon (Low)
gemini-4-carbon-medium|Gemini 4 Carbon (Medium)
gemini-4-carbon-high|Gemini 4 Carbon (High)
gemini-4-carbon-low|Gemini 4 Carbon (Low)
gemini-4-hydrogen-high|Gemini 4 Hydrogen (High)
gemini-4-hydrogen-xhigh|Gemini 4 Hydrogen (XHigh)
gemini-4-hydrogen-medium|Gemini 4 Hydrogen (Medium)
gemini-4-hydrogen-low|Gemini 4 Hydrogen (Low)
gemini-pro-orchestrator-neon|Orchestrator (Neon)
gemini-pro-orchestrator|Orchestrator (Carbon)
gemini-pro-orchestrator-argon|Orchestrator (Argon)
claude-opus-5-5-low|Claude Opus 5.5 (Low)
claude-opus-5-5-medium|Claude Opus 5.5 (Medium)
claude-opus-5-5-high|Claude Opus 5.5 (High)
claude-sonnet-5-5-low|Claude Sonnet 5.5 (Low)
claude-sonnet-5-5-medium|Claude Sonnet 5.5 (Medium)
claude-sonnet-5-5-high|Claude Sonnet 5.5 (High)"""
    rows = [line.split("|") for line in listing.splitlines()]
    families = {
        "gemini-4-neon": "Gemini 4 Neon", "gemini-4-carbon": "Gemini 4 Carbon",
        "gemini-4-hydrogen": "Gemini 4 Hydrogen", "gemini-pro-orchestrator-neon": "Orchestrator (Neon)",
        "gemini-pro-orchestrator": "Orchestrator (Carbon)", "gemini-pro-orchestrator-argon": "Orchestrator (Argon)",
        "claude-opus-5-5": "Claude Opus 5.5", "claude-sonnet-5-5": "Claude Sonnet 5.5",
    }
    menu = {"models": {"availableModels": [{"modelId": key, "name": name} for key, name in rows]},
            "configOptions": [
                {"id": "model", "currentValue": "gemini-4-neon",
                 "options": [{"value": key, "name": name} for key, name in families.items()]},
                {"id": "thought_level", "currentValue": "high",
                 "options": [{"value": key, "name": name} for key, name in
                             (("low", "Low"), ("medium", "Medium"), ("high", "High"), ("xhigh", "Extra"))]},
            ]}
    cli = {"items": [{"combination_id": key, "display_name": name} for key, name in rows], "limitations": []}
    result = probe.match_agy_catalog(cli, {"status": "authenticated", "observed_at": "sample", "menu": menu})
    assert len(result["items"]) == 20
    display_only = {"gemini-pro-orchestrator-neon", "gemini-pro-orchestrator", "gemini-pro-orchestrator-argon"}
    assert {item["combination_id"] for item in result["items"] if "dispatch" not in item} == display_only
    assert result["limitations"] == ["unmatched_combinations_display_only"]
    for item in result["items"]:
        identifier = item["combination_id"]
        if identifier in display_only:
            assert "combination_dispatch" not in item
            continue
        family, effort = identifier.rsplit("-", 1)
        assert item["dispatch"] == {"provider": "agy", "model": family, "reasoning_effort": effort}
        assert item["combination_dispatch"] == {"provider": "agy", "model": identifier}


def test_agy_menu_and_lease_cross_workspaces_but_auth_does_not(tmp_path, monkeypatch):
    program = _program(tmp_path / "agy", "pass")
    route = Route("agy", str(tmp_path), "acp", str(program), "fixture")
    calls = []

    def models(_path, *, env, cwd, timeout):
        calls.append((cwd, timeout))
        return {"source": "agy_models_cli", "status": "observed", "observed_at": utc_now(), "items": []}

    monkeypatch.setattr(probe, "probe_agy_models", models)
    assert (probe.AGY_MENU_SECONDS, probe.AGY_ADMISSION_MENU_SECONDS, probe.AGY_QUOTA_SECONDS) == (20, 15, 25)
    with closing(State(tmp_path / "state")) as state:
        first = probe.AgyProbes(state, route, cwd=tmp_path)
        second = probe.AgyProbes(state, route, cwd=tmp_path.parent)
        assert first.key != second.key
        with first._lease("menu") as acquired:
            assert acquired
            assert second.run("menu", timeout=probe.AGY_MENU_SECONDS)["attempt"]["status"] == "pending"
        saved = first.run("menu", timeout=probe.AGY_MENU_SECONDS)
        assert second.run("menu", timeout=probe.AGY_ADMISSION_MENU_SECONDS) == saved
        assert calls == [(first.cwd, 20)]
        assert probe.AgyProbes(state, route, env={"HOME": str(tmp_path / "other")}).read("menu") == {}


def test_agy_shared_probe_evidence_is_scoped_to_context_and_program(tmp_path, monkeypatch):
    program = _program(tmp_path / "agy", "pass")
    route = Route("agy", str(tmp_path), "acp", str(program), "fixture")
    env = {"HOME": route.home, "GEMINI_API_KEY": "fixture-token"}
    calls = []

    def observe(*args, **kwargs):
        calls.append((args, kwargs))
        return {"source": "agy_acp_session_new", "status": "authenticated", "observed_at": utc_now()}

    monkeypatch.setattr(probe, "probe_agy_auth", observe)
    root = tmp_path / "state"
    with closing(State(root)) as first, closing(State(root)) as second:
        initial = probe.AgyProbes(first, route, cwd=tmp_path, env=env)
        saved = initial.run("auth", timeout=1)
        another = probe.AgyProbes(second, route, cwd=tmp_path, env=env)
        assert another.run("auth", timeout=1) == saved
        assert another.read("menu") == {}
        other_route = replace(route, profile="another-profile")
        assert probe.AgyProbes(second, other_route, cwd=tmp_path, env=env).read("auth") == {}
        assert probe.AgyProbes(second, route, cwd=tmp_path.parent, env=env).read("auth") == {}
        assert probe.AgyProbes(second, route, cwd=tmp_path,
                               env={**env, "GEMINI_API_KEY": "different-fixture-token"}).read("auth") == {}
        assert all(b"fixture-token" not in path.read_bytes() for path in (root / "store").iterdir() if path.is_file())
        replacement = _program(tmp_path / "replacement", "pass")
        replacement.replace(program)
        new_program = probe.AgyProbes(second, route, cwd=tmp_path, env=env)
        assert new_program.identity != initial.identity
        assert new_program.read("auth") == {}
        assert new_program.run("auth", timeout=1)["evidence"]["status"] == "authenticated"
        assert len(calls) == 2
