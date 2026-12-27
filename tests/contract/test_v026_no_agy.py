"""Default agy discovery and unavailable-provider history through the MCP entry."""

from contextlib import closing
import fcntl
import json
import os
from subprocess import DEVNULL
from textwrap import dedent
from time import monotonic

import pytest

from chancery.native.process import ProcessExit, native_writer_state
from chancery.state.generation import open_state as State
from chancery.state.policy_file import INITIAL_POLICY_WITH_AGY
from tests.fixtures.modeb_policy import publish_fixture_policy
from tests.contract.mcp_cases import accepted, db_read, eventually, native_result, prompt, ref, refused, settled
from tests.contract.test_v026_crash_recovery import (
    _acp_start, _crash_codex, _written_head, observe_original_processes as observe_original_processes,
)
from tests.contract.test_v026_r7_process_recovery import gated_writer
from tests.contract.test_v026_turn_evidence import _agy_plan
from tests.contract.v024_cases import (
    V026_PROVIDERS, connect, dispatch_args, durable_admission, leave_original_process_unverified, plan_acp,
)
from tests.peers.control import BINARIES
from tests.unit.codex_service_cases import child_probe


def _cli_json(lab, *args):
    reply = lab.cli(*args)
    assert reply.returncode == 0, reply.stderr
    return json.loads(reply.stdout)


def _policy(lab, *, deny=None):
    data = INITIAL_POLICY_WITH_AGY + b"\n[delegation]\nmax_active = 1\n"
    if deny is not None:
        data += f'deny = ["{deny}"]\n'.encode()
    publish_fixture_policy(lab.root, data)


def _slot(lab, receipt):
    return db_read(lab, "SELECT c.state,c.basis FROM capacity c JOIN operation o ON o.id=c.op WHERE o.operation_id=?",
                   (receipt["operation_id"],))[0]


def _history(mcp, original, *, reason, scope="all"):
    task_id = original["task_id"]
    [listed] = mcp.call("tasks", provider=original["provider"], scope=scope)["tasks"]
    for head in (listed, mcp.call("status", task_id=task_id), mcp.call("wait", task_id=task_id, seconds=0),
                 mcp.call("result", task_id=task_id, section="usage")):
        assert ref(head) == ref(original)
        assert head["native_access"] == {"state": "unavailable", "reason": reason}
        assert "recovery" not in head


def test_agy_is_open_in_discovery_policy_inventory_and_dispatch(lab):
    same = lab.serve("--agy-binary", BINARIES["agy"], client_name="antigravity-client",
                     client_version="v1.0.0", protocol_version="2025-11-25")
    before = durable_admission(lab)
    denied = same.dispatch("agy", model="gemini-4-neon")
    refused(denied, "same_provider_delegation")
    assert denied["provider"] == denied["caller_family"] == "agy"
    assert same.call("list_delegates", requested_name="agy")["requested"]["reason"] == "same_family"
    assert durable_admission(lab) == before
    assert db_read(lab, "SELECT count(*) FROM operation") == [(0,)]
    assert db_read(lab, "SELECT count(*) FROM capacity") == [(0,)]
    assert not lab.peers.events("agy")

    _agy_plan(lab)
    mcp = connect(lab, "--agy-binary", BINARIES["agy"], codex=True)
    tools = {tool["name"]: tool["inputSchema"]["properties"] for tool in mcp.request("tools/list")["result"]["tools"]}
    for name in ("tasks", "info"):
        assert set(tools[name]["provider"]["enum"]) == set(V026_PROVIDERS) | {"grok"}
    assert set(tools["dispatch"]["provider"]["enum"]) == set(V026_PROVIDERS) | {"grok", "auto"}
    assert "skip" in tools["dispatch"]["permissions"]["properties"]["mode"]["enum"]
    assert (lab.root / "policy.toml").read_bytes() == INITIAL_POLICY_WITH_AGY
    policy = mcp.call("info", section="policy", provider="agy")["permissions"]["agy"]
    assert policy["default"] == "native"
    assert policy["allowed"] == ["native"]
    assert set(policy["options"]) == {"native", "auto-approve", "skip"}
    assert policy["options"]["auto-approve"]["approval_callbacks"]["description"].endswith(
        "The outside edit requested approval."
    )
    for option in policy["options"].values():
        assert option["network"] == {"description": "unknown", "source": None}
        assert option["file_writes"]["source"] == "agy_native_acp_permission_probe"
    assert mcp.call("list_delegates", requested_name="Antigravity CLI")["requested"]["provider"] == "agy"
    assert "agy" in mcp.call("info", section="agents")["catalogs"]
    assert not lab.peers.events("agy")

    original = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")
    completed = settled(mcp, original["task_id"])
    assert mcp.call("result", task_id=original["task_id"], turn_id=completed["turn_id"])["text"] == "KITE-ACK"
    inventory_program = lab.directory / "agy-inventory"
    inventory_program.write_text("#!/bin/sh\n[ \"$1\" = --version ] && echo 1.5.23\n")
    inventory_program.chmod(0o700)
    _cli_json(lab, "agents", "probe", "--state-dir", lab.root, "--agy-binary", inventory_program, "--cc-switch", "no")
    inventory = _cli_json(lab, "agents", "list", "--state-dir", lab.root, "--json")
    assert any(entry["family"] == "agy" for entry in inventory["entries"])
    assert mcp.close() == 0

    before = durable_admission(lab)
    operations = db_read(lab, "SELECT * FROM operation")
    capacity = db_read(lab, "SELECT * FROM capacity")
    native_calls = lab.peers.received("agy")
    denied = same.call("followup", task_id=original["task_id"], instruction="unused", request_key="same-family")
    refused(denied, "same_provider_delegation")
    assert denied["provider"] == denied["caller_family"] == "agy"
    assert denied["task_id"] == original["task_id"]
    assert same.close() == 0
    assert durable_admission(lab) == before
    assert db_read(lab, "SELECT * FROM operation") == operations
    assert db_read(lab, "SELECT * FROM capacity") == capacity
    assert lab.peers.received("agy") == native_calls
    assert len(lab.peers.received("agy", method="session/prompt")) == 1
    assert not lab.peers.events("agy", connection=2)


def test_old_policy_bytes_still_define_empty_allowlist_and_route_intersections(lab):
    old_policy = b"""schema = 1
# Keep formatting and route-specific restrictions in the existing file.
[permissions.kimi]
allowed = ["yolo", "default"]
default = "yolo"
[routes.retained.permissions.kimi]
allowed = ["default"]
default = "default"
[delegation]
allow = []
"""
    publish_fixture_policy(lab.root, old_policy)
    mcp = connect(lab, "--route-id", "retained", codex=True)
    view = mcp.call("info", section="policy")
    assert view["permissions"]["agy"]["default"] == "native"
    assert view["permissions"]["agy"]["effective"]["allowed"] == ["native"]
    assert view["permissions"]["kimi"]["effective"]["allowed"] == ["default"]
    assert view["delegation"]["allow"] == []
    refused(mcp.dispatch("agy"), "delegation_not_allowed")
    assert not lab.peers.events("agy")
    assert (lab.root / "policy.toml").read_bytes() == old_policy
    assert mcp.close() == 0


def test_terminal_history_scope_usage_and_same_key_retry_during_local_close(lab):
    _policy(lab)
    _agy_plan(lab)
    args = dispatch_args(lab, "agy", "original", model="gemini-4-neon")
    owner = connect(lab, "--agy-binary", BINARIES["agy"], family="kimi")
    original = accepted(owner.call("dispatch", **args), "agy")
    terminal = settled(owner, original["task_id"])
    task_id = terminal["task_id"]
    ticket = db_read(lab, "SELECT s.ticket FROM subscription s JOIN operation o ON o.id=s.op JOIN task t ON t.id=o.task WHERE t.task_id=?", (task_id,))
    assert len(ticket) == 1
    assert _slot(lab, original) == ("released", "native_terminal")
    original_answer = owner.call("result", task_id=task_id, turn_id=terminal["turn_id"])
    _policy(lab, deny="agy")
    reader = connect(lab, "--agy-binary", BINARIES["agy"], codex=True)
    _history(owner, terminal, reason="denied_by_policy", scope="mine")
    _history(reader, terminal, reason="denied_by_policy")
    assert reader.call("tasks", provider="agy", scope="mine")["tasks"] == []
    answer = reader.call("result", task_id=task_id, turn_id=terminal["turn_id"])
    assert answer["text"] == original_answer["text"] == "KITE-ACK"
    assert answer["snapshot_sha256"] == original_answer["snapshot_sha256"]
    assert answer["final"] == original_answer["final"]
    reports = reader.call("info", section="calls", provider="agy")["records"]
    assert any(row["operation_id"] == terminal["operation_id"] for row in reports)
    usage = eventually(lambda: _cli_json(lab, "usage", "report", "--state-dir", lab.root, "--provider", "agy"),
                       lambda report: bool(report["records"]))
    assert any(row["provider"] == "agy" and row["turn_id"] == terminal["turn_id"] for row in usage["records"])

    close_id = reader.begin_call("close", task_id=task_id)
    retry_id = owner.begin_call("dispatch", **args)
    closed = reader.receive_call(close_id)
    retry = owner.receive_call(retry_id)
    assert closed["task_closed"] and closed["native_close"] == "unconfirmed" and ref(closed) == ref(terminal)
    assert retry["replayed"] and ref(retry) == ref(terminal)
    assert reader.call("close", task_id=task_id)["replayed"]
    assert db_read(lab, "SELECT state FROM subscription WHERE ticket=?", ticket[0]) == [("closed",)]
    assert db_read(lab, "SELECT count(*) FROM task WHERE json_extract(head,'$.closed')=1") == [(1,)]
    assert _slot(lab, original) == ("released", "native_terminal")
    refused(reader.call("dispatch", **(args | {"request_key": "different"})), "delegation_denied")
    _policy(lab)
    follow = reader.call("followup", task_id=task_id, instruction="new", request_key="after-close")
    refused(follow, "recovery_unavailable")
    assert follow["reason"] == "task_closed"
    assert not lab.peers.events("agy", connection=2)
    assert len(lab.peers.received("agy", method="session/prompt")) == 1
    assert not lab.peers.received("agy", method="session/close")
    assert reader.close() == owner.close() == 0


def test_stranded_unsent_prompt_releases_single_slot_without_original_program(lab):
    _policy(lab)
    ready = lab.directory / "before-native-start"
    env = child_probe(lab, dedent(f"""
        from pathlib import Path
        from time import sleep
        from chancery.tasks.modeb_controller import ModeBController

        original_begin = ModeBController.begin

        def pause(controller, operation, *args):
            if operation.provider == "agy":
                Path({str(ready)!r}).touch()
                sleep(15)
            return original_begin(controller, operation, *args)

        ModeBController.begin = pause
    """), name="original-prompt-intent")
    owner = connect(lab, "--agy-binary", BINARIES["agy"], env=env)
    args = dispatch_args(lab, "agy", "unsent", model="gemini-4-neon")
    original = accepted(owner.call("dispatch", **args), "agy")
    eventually(ready.exists, bool)
    assert _slot(lab, original) == ("held", None)
    assert owner.kill() < 0

    reader = connect(lab, "--agy-binary", lab.directory / "absent-agy")
    plan_acp(lab, "kimi", "independent")
    eventually(lambda: _slot(lab, original), lambda item: item[0] == "released")
    other = accepted(reader.dispatch("kimi", instruction="independent"), "kimi")
    assert settled(reader, other["task_id"])["prompt_terminal"]
    assert _slot(lab, original) == ("released", "not_sent")
    _history(reader, original, reason="program_missing")
    assert reader.call("dispatch", **args)["replayed"]
    closed = reader.call("close", task_id=original["task_id"])
    assert closed["task_closed"] and closed["native_close"] == "unconfirmed" and not closed["prompt_terminal"]
    assert not lab.peers.events("agy")
    assert reader.close() == 0


@pytest.mark.parametrize("evidence", ("alive_then_exited", "identity_missing", "send_unknown"))
def test_local_close_retains_uncertain_capacity_and_only_releases_verified_exit(lab, evidence):
    _policy(lab)
    provider = "dsh"
    executable = gated_writer(lab, provider)
    session = "local-closure-writer"
    lab.peers.plan(provider, [
        *_acp_start(lab, provider, session),
        prompt(session, "old"), {"gate": "await-stop"},
    ])
    marker = lab.directory / "finish-work"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.native import process
        from chancery.tasks import modeb_controller

        process.writer_launch_identity = lambda pid, _: {{"pid": pid, "scope": "local-writer-fixture"}}
        modeb_controller.snapshot_writer_processes = lambda identity: identity
        def inspect(identity):
            if (identity or {{}}).get("scope") != "local-writer-fixture":
                return process.ProcessExit.UNKNOWN
            return process.ProcessExit.EXITED if Path({str(marker)!r}).exists() else process.ProcessExit.ALIVE
        process.native_writer_state = inspect
    """)
    owner = connect(lab, "--dsh-binary", executable, env=env)
    args = dispatch_args(lab, provider, "original")
    receipt = accepted(owner.call("dispatch", **args), provider)
    lab.peers.wait_gate(provider, "await-stop")
    original = _written_head(owner, receipt)
    [(binding,)] = db_read(lab, "SELECT binding FROM turn WHERE turn_id=?", (original["turn_id"],))
    writer = json.loads(binding)["writer_process_identity"]
    try:
        if evidence == "identity_missing":
            leave_original_process_unverified(lab, original)
        elif evidence == "send_unknown":
            # Model a durable record stranded between starting an attempt and
            # committing its write result, even when the process visibly exits.
            with closing(State(lab.root)) as state, state.write() as tx:
                tx._db.execute("""
                    UPDATE action SET phase='attempting',receipt=NULL
                    WHERE op=(SELECT id FROM operation WHERE operation_id=?) AND kind='prompt'
                """, (original["operation_id"],))
        assert owner.kill() < 0
        assert writer["pid"] == lab.peers.events(provider)[0]["pid"] and not marker.exists()
        _policy(lab, deny=provider)
        reader = connect(lab, "--dsh-binary", executable, env=env)
        task_id = original["task_id"]
        _history(reader, original, reason="denied_by_policy")
        close_id = reader.begin_call("close", task_id=task_id)
        second = connect(lab, "--dsh-binary", executable, env=env)
        retried = second.call("dispatch", **args)
        closed = reader.receive_call(close_id)
        assert retried["replayed"] and ref(retried) == ref(original)
        assert closed.get("task_closed") and closed["native_close"] == "unconfirmed", closed
        assert not closed["prompt_terminal"] and second.call("close", task_id=task_id)["replayed"]
        blocked = second.dispatch("kimi", key="other", instruction="next")
        refused(blocked, "capacity_reached")
        assert blocked["read"]["arguments"]["tasks"] == [{"task_id": task_id, "operation_id": original["operation_id"]}]
        [occupant] = blocked["occupants"]
        assert occupant["reason"] == {
            "alive_then_exited": "original_native_process_alive",
            "identity_missing": "native_process_identity_unavailable",
            "send_unknown": "native_prompt_send_unknown",
        }[evidence]
        assert not lab.peers.received(provider, method="session/close")
    finally:
        (lab.directory / "finish-work").touch()
        eventually(lambda: lab.peers.events(provider), lambda rows: any(r["event"] == "exit" for r in rows))

    if evidence == "alive_then_exited":
        eventually(lambda: reader.call("status", task_id=task_id), lambda head: head["prompt_terminal"])
        plan_acp(lab, "kimi", "next")
        another = accepted(second.dispatch("kimi", key="other", instruction="next"), "kimi")
        settled(second, another["task_id"])
        head = reader.call("status", task_id=task_id)
        assert head["prompt_terminal"] and head["terminal_basis"]["reason"] == "original_native_process_exited"
        assert _slot(lab, original) == ("released", "native_terminal")
    else:
        refused(second.dispatch("kimi", key="other", instruction="next"), "capacity_reached")
        assert _slot(lab, original) == ("held_unknown" if evidence == "send_unknown" else "held", None)
        assert not reader.call("status", task_id=task_id)["prompt_terminal"]
    assert not lab.peers.events(provider, connection=2)
    assert reader.close() == second.close() == 0


def test_directed_agy_catalog_refresh_is_explicit_cached_and_used_for_admission(lab):
    from tests.unit.test_v027_agy_probe import SESSION, _auth_steps

    lab.peers.plan("agy", _auth_steps({"result": SESSION}, closes=True))
    _agy_plan(lab, connection=2)
    mcp = connect(lab, "--agy-binary", BINARIES["agy"])
    mcp.call("list_delegates")
    mcp.call("info", section="agents")
    assert not lab.peers.events("agy")

    catalog = mcp.call("info", section="agents", provider="agy")["catalogs"]["agy"]
    menu = catalog["cli_menu"]
    assert menu["source"] == "agy_models_cli"
    assert menu["auth"]["status"] == "authenticated"
    mapped = next(row for row in menu["items"] if row["combination_id"] == "gemini-4-neon-low")
    assert mapped["combination_dispatch"] == {"provider": "agy", "model": "gemini-4-neon-low"}
    assert mcp.call("info", section="agents", provider="agy")["catalogs"]["agy"]["cli_menu"] == menu
    methods = [message["method"] for message in lab.peers.received("agy", connection=1)]
    assert methods == ["initialize", "session/new", "session/close"]
    assert not lab.peers.events("agy", connection=2)

    original = accepted(mcp.dispatch("agy", key="mapped", model=mapped["combination_dispatch"]["model"]), "agy")
    settled(mcp, original["task_id"])
    [(saved,)] = db_read(lab, "SELECT selection FROM operation WHERE operation_id=?",
                        (original["operation_id"],))
    assert json.loads(saved)["settings"]["resolved"] == {
        "model": "gemini-4-neon", "reasoning_effort": "low", "permissions.mode": "native",
    }
    assert mcp.close() == 0


@pytest.mark.parametrize("refresh", ("mcp", "cli"))
def test_agy_explicit_auth_recovers_from_an_earlier_task_failure(lab, refresh):
    from tests.unit.test_v027_agy_probe import SESSION, _auth_steps

    _policy(lab)
    lab.peers.plan("agy", _auth_steps({"error": {"code": -32000, "message": "Authentication required"}}))
    lab.peers.plan("agy", _auth_steps({"result": SESSION}, closes=True), connection=2)
    _agy_plan(lab, connection=3)
    mcp = connect(lab, "--agy-binary", BINARIES["agy"])

    first = accepted(mcp.dispatch("agy", key="failed-auth"), "agy")
    failed = eventually(lambda: mcp.call("status", task_id=first["task_id"]),
                        lambda row: row.get("state") == "failed")
    assert failed["diagnostic"]["code"] == "auth_required"
    eventually(lambda: _slot(lab, first)[0], lambda state: state == "released")
    assert mcp.call("list_delegates", requested_name="agy")["requested"]["reason"] == "auth_required"
    refused(mcp.dispatch("agy", key="still-blocked"), "provider_unavailable")
    assert not lab.peers.events("agy", connection=2)

    if refresh == "cli":
        inventory = _cli_json(lab, "agents", "probe", "--state-dir", lab.root, "--agy-binary", BINARIES["agy"],
                              "--cc-switch", "no")
        [entry] = [entry for entry in inventory["entries"] if entry["family"] == "agy"]
        assert entry["auth"]["status"] == "authenticated"
    page = mcp.call("info", section="agents", provider="agy")
    assert page["catalogs"]["agy"]["auth"] == "authenticated"
    assert page["catalogs"]["agy"]["cli_menu"]["auth"]["status"] == "authenticated"
    assert page["route_facts"]["agy"].get("program_reason") != "auth_required"
    assert [row["method"] for row in lab.peers.received("agy", connection=2)] == [
        "initialize", "session/new", "session/close",
    ]
    assert not lab.peers.events("agy", connection=3)
    receipt = accepted(mcp.dispatch("agy", key="recovered", model="gemini-4-neon", reasoning_effort="low"), "agy")
    settled(mcp, receipt["task_id"])
    assert mcp.close() == 0


def test_agy_cli_auth_and_two_mcp_services_share_cooldown_without_blocking_first_dispatch(lab):
    from tests.unit.test_v027_agy_probe import SESSION, _auth_steps

    _policy(lab)
    steps = _auth_steps({"result": SESSION}, closes=True)
    steps.insert(4, {"gate": "hold-auth"})
    lab.peers.plan("agy", steps)
    _agy_plan(lab, connection=2)
    owner = lab.start(lab.command, "agents", "probe", "--state-dir", lab.root,
                      "--agy-binary", BINARIES["agy"], "--cc-switch", "no", stdin=DEVNULL, text=True)
    lab.peers.wait_for("agy", lambda row: row["event"] == "gate_waiting" and row["gate"] == "hold-auth")
    first = connect(lab, "--agy-binary", BINARIES["agy"])
    second = connect(lab, "--agy-binary", BINARIES["agy"])
    try:
        first.call("list_delegates")
        first.call("info", section="agents")
        assert not lab.peers.events("agy", connection=2)
        started = monotonic()
        receipt = accepted(first.dispatch("agy", key="while-auth", model="gemini-4-neon"), "agy")
        assert monotonic() - started < 3
        settled(first, receipt["task_id"])
        pending = second.call("info", section="agents", provider="agy")["catalogs"]["agy"]
        assert pending["cli_menu"]["auth"] == {"status": "pending"}
        assert not lab.peers.events("agy", connection=3)
    finally:
        lab.peers.release("agy", "hold-auth")
    stdout, stderr = owner.communicate(timeout=10)
    assert owner.returncode == 0, (stdout, stderr)
    for service in (first, second):
        catalog = service.call("info", section="agents", provider="agy")["catalogs"]["agy"]
        assert catalog["auth"] == "authenticated"
        assert catalog["cli_menu"]["auth"]["status"] == "authenticated"
        assert catalog["cli_menu"]["observed_at"] == pending["cli_menu"]["observed_at"]
    assert not lab.peers.events("agy", connection=3)
    assert first.close() == second.close() == 0


def test_agy_first_dispatch_reports_pending_menu_before_admission(lab):
    from chancery.agents.probe import AgyProbes
    from chancery.agents.routes import Route
    from chancery.state import _open_private

    _policy(lab)
    route = Route("agy", lab.env["HOME"], "acp", str(BINARIES["agy"]), "fixture")
    mcp = connect(lab, "--agy-binary", BINARIES["agy"])
    with closing(State(lab.root)) as state:
        probes = AgyProbes(state, route, env=lab.env, cwd=lab.cwd)
        with probes._lease("menu") as acquired:
            assert acquired
            started = monotonic()
            rejected = mcp.dispatch("agy", key="waiting-menu", model="gemini-4-neon")
            refused(rejected, "provider_unavailable")
            assert rejected["reason"] == "agy_menu_pending"
            assert rejected["read"] == {"tool": "info", "arguments": {"section": "agents", "provider": "agy"}}
            assert monotonic() - started < 3
            assert db_read(lab, "SELECT count(*) FROM operation") == [(0,)]
            assert not lab.peers.events("agy")

    _agy_plan(lab)
    receipt = accepted(mcp.dispatch("agy", key="waiting-menu", model="gemini-4-neon"), "agy")
    settled(mcp, receipt["task_id"])
    assert mcp.close() == 0


def test_agy_first_dispatch_reports_slow_menu_within_admission_budget(lab):
    from chancery.agents.probe import AGY_ADMISSION_MENU_SECONDS
    from tests.unit.test_v027_agy_probe import _program

    binary = _program(lab.directory / "agy-menu-slow", """
        from pathlib import Path
        import sys
        from time import sleep

        if sys.argv[1:] == ["--version"]:
            print("1.5.23")
        elif sys.argv[1:] == ["models"]:
            Path(__file__).with_suffix(".models").touch()
            sleep(30)
        else:
            raise AssertionError("unexpected native auth or task launch")
    """)
    _policy(lab)
    mcp = connect(lab, "--agy-binary", binary)
    mcp.call("list_delegates")
    mcp.call("info", section="agents")
    witness = binary.with_suffix(".models")
    assert not witness.exists()
    started = monotonic()
    rejected = mcp.dispatch("agy", key="slow-menu", model="gemini-4-neon")
    refused(rejected, "provider_unavailable")
    assert rejected["reason"] == "agy_menu_timed_out"
    assert witness.exists()
    assert rejected["read"] == {"tool": "info", "arguments": {"section": "agents", "provider": "agy"}}
    assert AGY_ADMISSION_MENU_SECONDS <= monotonic() - started < AGY_ADMISSION_MENU_SECONDS + 4
    assert db_read(lab, "SELECT count(*) FROM operation") == [(0,)]
    assert mcp.close() == 0


@pytest.mark.usefixtures("observe_original_processes")
def test_disabled_codex_history_settles_verified_exit_without_reopening_app_server(lab):
    _policy(lab)
    original = _crash_codex(lab, keep_process_identity=True)
    _policy(lab, deny="codex")
    reader = connect(lab, codex=True)
    head = eventually(lambda: reader.call("status", task_id=original["task_id"]),
                      lambda reply: reply["prompt_terminal"])
    _history(reader, original, reason="denied_by_policy")
    assert ref(head) == ref(original)
    assert head["terminal_basis"]["reason"] == "original_native_process_exited"
    assert _slot(lab, original) == ("released", "native_terminal")
    closed = reader.call("close", task_id=original["task_id"])
    assert closed["task_closed"] and closed["native_close"] == "unconfirmed"
    assert not lab.peers.events("codex", connection=2)
    assert reader.close() == 0


def test_unavailable_task_can_settle_a_saved_native_terminal_without_reopening(lab):
    _policy(lab)
    _agy_plan(lab)
    owner = connect(lab, "--agy-binary", BINARIES["agy"])
    original = accepted(owner.dispatch("agy", model="gemini-4-neon"), "agy")
    terminal = settled(owner, original["task_id"])
    assert owner.close() == 0
    operation_id = terminal["operation_id"]
    sql = """
        SELECT c.proof,b.terminal_basis FROM capacity c JOIN operation o ON o.id=c.op
        JOIN turn b ON b.op=o.id WHERE o.operation_id=?
    """
    [saved] = db_read(lab, sql, (operation_id,))
    # The verified terminal and capacity release are a single transaction.
    assert all(json.loads(value) for value in saved)
    reader = connect(lab, "--agy-binary", lab.directory / "missing-agy")
    plan_acp(lab, "kimi", "independent")
    other = accepted(reader.dispatch("kimi", instruction="independent"), "kimi")
    settled(reader, other["task_id"])
    assert _slot(lab, terminal) == ("released", "native_terminal")
    assert db_read(lab, sql, (operation_id,)) == [saved]
    _history(reader, terminal, reason="program_missing")
    assert not lab.peers.events("agy", connection=2)
    assert reader.close() == 0


@pytest.mark.parametrize("provider", ("agy", "codex"))
def test_service_does_not_probe_a_disabled_provider(lab, provider):
    witness = lab.directory / "version-started"
    binary = lab.directory / provider
    binary.write_text('#!/bin/sh\nprintf "%s\\n" "$1" >> "$CHANCERY_VERSION_WITNESS"\necho 1.2.3\n')
    binary.chmod(0o700)
    env = {"CHANCERY_VERSION_WITNESS": str(witness)}
    _policy(lab, deny=provider)
    mcp = connect(lab, f"--{provider}-binary", binary, env=env)
    assert mcp.call("info", section="agents", provider=provider)["catalogs"][provider]["reason"] == "denied_by_policy"
    assert not witness.exists()
    assert mcp.close() == 0

    _policy(lab)
    mcp = connect(lab, f"--{provider}-binary", binary, env=env)
    assert witness.read_text().splitlines() == ["--version"]
    assert mcp.close() == 0


@pytest.mark.parametrize("provider", ("agy", "codex"))
def test_policy_disabled_between_followup_admission_and_reconnect(lab, provider):
    from tests.contract.mcp_cases import retired
    from tests.peers.codex_frames import turn_steps
    from tests.unit.codex_service_cases import delivered_answer, finish_turn, opening

    marker = lab.directory / "disable-on-reconnect"
    denied = INITIAL_POLICY_WITH_AGY + f'\n[delegation]\ndeny=["{provider}"]\n'.encode()
    from tests.contract.test_v027_task_fences import _revoke_at
    env = _revoke_at(lab, "ModeBController", "_begin_acp" if provider == "agy" else "_begin_codex", denied, marker)
    if provider == "agy":
        _agy_plan(lab)
    else:
        lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab)])
    mcp = connect(lab, codex=provider == "codex", env=env)
    args = {"model": "gemini-4-neon"} if provider == "agy" else {}
    first = accepted(mcp.dispatch(provider, **args), provider)
    if provider == "codex":
        delivered_answer(mcp, first)
    else:
        settled(mcp, first["task_id"])
    if provider == "codex":
        assert mcp.close() == 0
        mcp = connect(lab, codex=True, env=env)
    else:
        retired(lab, mcp, first["task_id"])
    marker.touch()
    followup = accepted(mcp.call("followup", task_id=first["task_id"], request_key="blocked-reconnect",
                                instruction="Continue"), provider)
    head = eventually(lambda: mcp.call("status", task_id=first["task_id"]),
                      lambda reply: reply.get("state") == "failed")
    assert ref(head) == ref(followup)
    assert not marker.exists()
    assert head["write_status"] == "not_written"
    assert head["native_access"]["reason"] == "denied_by_policy"
    assert _slot(lab, followup)[0] == "released"
    assert not lab.peers.events(provider, connection=2)
    assert mcp.close() == 0
