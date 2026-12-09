"""Use the MCP and hook entries with isolated agy process-identity observations."""

from contextlib import closing
from io import BytesIO
import json
import os
import shlex
import subprocess
import sys

import pytest

from chancery.hosts import CLAUDE_CEILING_BYTES, render, watch
from chancery.state import State, _flock_try, _open_private
from chancery.state.v026_notifications import notifications
from chancery.state.v026_schema import subscription_layout
from fixtures.hosts.interaction_wire import prefix, terminal_steps, until
from tests.contract.mcp_cases import db_read, details
from tests.contract.test_hosts import _child_patch
from tests.contract.test_v026_native_watch import _subscription
from tests.peers.control import startup_steps
from tests.unit.test_v027_agy_subscription_upgrade import make_legacy


AGY_SESSION = "ANTIGRAVITY_CONVERSATION_ID"
ORIGIN = "conversation-one"
OTHER = "conversation-two"


@pytest.fixture
def host(lab):
    instrumentation = _child_patch(lab, """
import os
import sys

from chancery.hosts import agy, watch
from chancery.state.v026_notifications import Notifications

def native_owner():
    if pid := os.environ.get("TEST_AGY_OWNER"):
        return {"pid": int(pid), "scope": "synthetic-boot", "birth": pid}

agy.native_owner = native_owner
if "TEST_AGY_TIMEOUT" in os.environ:
    watch.WATCH_SECONDS["agy"] = float(os.environ["TEST_AGY_TIMEOUT"])
if sys.argv[1] == "hook" and os.environ.get("TEST_AGY_INTERRUPTED_WRITE"):
    def exit_before_receipt(self, *args, **kwargs):
        os._exit(27)
    Notifications.record_delivery = exit_before_receipt
if sys.argv[1] == "serve" and os.environ.get("TEST_AGY_INTERRUPTED_READ"):
    from chancery.api.stdio import Server

    enqueue = Server._enqueue
    def interrupted_read(self, payload, call=None, **kwargs):
        if call is not None and call.rpc_id == "partial-read":
            self._finish_reply(call, "stdout", "interrupted", len(payload), 0, "Offline output interruption")
            return False
        return enqueue(self, payload, call, **kwargs)
    Server._enqueue = interrupted_read
""")

    def env(owner="101", session=None, **extra):
        result = {**instrumentation, "TEST_AGY_OWNER": owner, **extra}
        return {**result, AGY_SESSION: session} if session is not None else result

    return env


def _serve(lab, host, owner="101", **env):
    return lab.serve(client_name="antigravity-client", env=host(owner, **env))


def _command(receipt):
    action = receipt["notification"]["host_action"]
    assert action["tool"] == "run_command"
    assert action["arguments"]["WaitMsBeforeAsync"] == 500
    command = action["arguments"]["CommandLine"]
    assert "&&" not in command
    return shlex.split(command)


def _start(lab, owner, *, key="agy-watch", gate="finish", connection=1):
    startup, session = prefix(lab, "kimi", connection=connection)
    steps = [*startup, {"gate": gate}, *terminal_steps(session, "original offline answer")]
    lab.peers.plan("kimi", steps, connection=connection)
    receipt = owner.dispatch("kimi", key=key, instruction="business instruction with shell syntax: $other && exit")
    lab.peers.wait_gate("kimi", gate, connection=connection)
    return receipt


def _status(owner, receipt):
    operation = receipt["operation_id"]
    view = owner.call("wait", **receipt["notification"]["read"]["arguments"])
    return next(item for name in ("in_flight", "needs_interaction", "completed", "unknown")
                for item in view[name] if item["operation_id"] == operation)


def _watch_status(owner, receipt):
    if status := receipt["notification"].get("status_read"):
        return owner.call(status["tool"], **status["arguments"])["notification"]
    return _status(owner, receipt)["notification"]


def _public_id(value):
    return value.partition(".")[0]


def _watch_result(lab, argv, env):
    run = lab.cli(*argv[1:], env=env)
    assert run.returncode == 0 and run.stderr == "", run
    return json.loads(run.stdout)


def _watch_lease_is_free(lab, ticket):
    path = watch.agy.receiver_path(lab.root, _public_id(ticket))
    try:
        fd = _open_private(path, os.O_RDONLY)
    except FileNotFoundError:
        return False
    try:
        return _flock_try(fd)
    finally:
        os.close(fd)


def _running_watch(lab, argv, env):
    child = lab.start(*argv, env=env)
    until(lambda: _watch_holds_lease(lab, argv[-1]), bool, description="watch did not take the ticket lease", timeout=6)
    assert child.poll() is None
    return child


def _watch_holds_lease(lab, ticket):
    return watch.agy.receiver_path(lab.root, _public_id(ticket)).exists() and not _watch_lease_is_free(lab, ticket)


def _output(child):
    data, stderr = child.communicate(timeout=8)
    assert child.returncode == 0 and stderr == b"", (data, stderr)
    assert len(data.splitlines()) == 1
    return json.loads(data)


def test_agy_native_process_proof_distinguishes_two_cli_ancestors():
    if sys.platform not in {"darwin", "linux"}:
        pytest.skip("native process identity is unavailable on this platform")
    child = """
from pathlib import Path
import json, os, subprocess
from chancery.hosts import agy

# The test wrapper stands in for the agy executable. Keep the kernel's
# ancestry, birth time and host-scope detection in use.
observed = subprocess.check_output(["/bin/ps", "-o", "comm=", "-p", str(os.getppid())], text=True).strip()
agy._NATIVE_COMMANDS = {Path(observed).name}
print(json.dumps(agy.native_owner()))
"""
    parent = "import subprocess, sys; subprocess.run([sys.executable, '-c', sys.argv[1]], check=True, timeout=4)"
    args = [sys.executable, "-c", parent, child]
    with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as first:
        with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as second:
            one, err_one = first.communicate(timeout=6)
            two, err_two = second.communicate(timeout=6)
            assert (first.returncode, second.returncode) == (0, 0), (err_one, err_two)
            assert json.loads(one)["pid"] == first.pid
            assert json.loads(two)["pid"] == second.pid
            assert json.loads(one) != json.loads(two)


def test_agy_watch_delivers_original_terminal_after_late_binding(lab, host):
    owner, other = _serve(lab, host), _serve(lab, host, "202")
    receipt = _start(lab, owner)
    n = receipt["notification"]
    ticket, command = n["ticket"], _command(receipt)
    assert command[:-1] == [str(lab.command), "hook", "watch", "--state-dir", str(lab.root), "--ticket"]
    assert _public_id(command[-1]) == ticket and len(command[-1].partition(".")[2]) > 32
    assert (n["mode"], n["state"], n["bound"], n["can_end_turn"]) == ("event_wake", "pending_binding", False, False)
    assert _watch_status(owner, receipt)["state"] == "pending_binding"
    assert _status(owner, receipt)["notification"]["state"] == "binding_unverified"
    assert "notification" not in _status(other, receipt)
    assert other.call("wait", **n["status_read"]["arguments"])["code"] == "binding_mismatch"
    replay = owner.dispatch("kimi", key="agy-watch", instruction="business instruction with shell syntax: $other && exit")
    assert replay["replayed"] and "host_action" not in replay["notification"]
    assert _watch_result(lab, [*command[:-1], ticket], host("101", OTHER))["state"] == "watch_binding_unverified"
    assert _subscription(lab, ticket) == ("pending_binding", "pending", None)
    assert watch.WATCH_SECONDS["agy"] == 590 and watch.WATCH_BYTES["agy"] == CLAUDE_CEILING_BYTES
    lab.peers.release("kimi", "finish")
    until(lambda: _status(owner, receipt), lambda item: item["prompt_terminal"], description="original did not finish")

    # The second CLI has a valid native session and the stolen ticket before any watch ran.
    for env in (host("202", OTHER), host("101"), host("101", "\ninvalid"), host("202", ORIGIN)):
        rejected = _watch_result(lab, command, env)
        assert rejected["state"] == "watch_binding_unverified" and "read" not in rejected
        assert _subscription(lab, ticket) == ("pending_binding", "pending", None)

    first = _watch_result(lab, command, host("101", ORIGIN))
    assert first["event"] == "completed" and first["prompt_terminal"] is True
    assert type(first["final"]) is bool and first["ref"]["operation_id"] == receipt["operation_id"]
    assert "original offline answer" not in json.dumps(first)
    denied = _watch_result(lab, command, host("101", OTHER))
    assert denied["state"] == "watch_binding_unverified"
    assert _watch_status(owner, receipt)["bound"] is True
    assert _watch_status(owner, receipt)["can_end_turn"] is False

    args = first["read"]["arguments"]
    assert other.call("wait", **args)["code"] == "binding_mismatch"
    assert other.call("wait", notification_id=ticket, seconds=0)["code"] == "binding_mismatch"
    notice = _public_id(args["notification_id"])
    assert owner.call("wait", notification_id=notice, seconds=0)["code"] == "binding_mismatch"
    assert owner.call("wait", notification_id=notice + ".wrong-read-key", seconds=0)["code"] == "binding_mismatch"
    assert db_read(lab, "SELECT state FROM v026_delivery WHERE notification_id=?", (notice,)) == [
        ("host_received",),
    ]
    readback = owner.call("wait", **args)
    assert readback["ref"] == first["ref"] and readback["final"] == first["final"]
    until(lambda: _subscription(lab, ticket), lambda row: row[0] == "closed", description="notification not consumed")
    [consumption] = db_read(lab, "SELECT state,consumption_json FROM v026_delivery")
    assert consumption[0] == "consumed" and json.loads(consumption[1])["host_session"] == ORIGIN
    assert owner.call("wait", **args)["ref"] == first["ref"]
    assert _watch_status(owner, receipt)["state"] == "closed"
    ended = _watch_result(lab, command, host("101", ORIGIN))
    assert ended["ref"] == first["ref"] and ended["final"] == first["final"]
    assert ended["state"] == "watch_ended" and _watch_lease_is_free(lab, ticket)
    assert db_read(lab, "SELECT count(*) FROM v025_wake_plan") == [(0,)]


def test_agy_replay_does_not_transfer_a_ticket_and_wait_on_old_root_never_upgrades(lab, host):
    with closing(State(lab.root)) as state:
        make_legacy(state)
    owner = _serve(lab, host)
    receipt = _start(lab, owner, key="old-root")
    n = receipt["notification"]
    assert (n["mode"], n["state"], n["reason"]) == ("wait_only", "failed", "agy_subscription_upgrade_required")
    assert _status(owner, receipt)["notification"]["reason"] == "agy_subscription_upgrade_required"
    lab.peers.release("kimi", "finish")
    assert until(lambda: _status(owner, receipt), lambda item: item["prompt_terminal"],
                 description="original fallback did not complete")
    with closing(State(lab.root)) as state, state.read() as db:
        assert subscription_layout(db) == "legacy"
        assert db.execute("SELECT count(*) FROM v026_subscription").fetchone()[0] == 0
    other = _serve(lab, host, "202")
    replay = other.dispatch("kimi", key="old-root", instruction="business instruction with shell syntax: $other && exit")
    assert replay["replayed"] and "host_action" not in replay["notification"]


def test_agy_watch_releases_lease_on_timeout_pause_and_abnormal_watch_exit(lab, host):
    owner = _serve(lab, host)
    receipt = _start(lab, owner)
    argv = _command(receipt)
    ticket = _public_id(argv[-1])
    env = host("101", ORIGIN)
    expired = _watch_result(lab, argv, {**env, "TEST_AGY_TIMEOUT": ".35"})
    assert expired["state"] == "no_new_event" and "沿原票重挂" in expired["message"] and "event" not in expired
    assert _watch_lease_is_free(lab, ticket)
    assert _subscription(lab, ticket) == ("active", "session", ORIGIN)
    assert _watch_status(owner, receipt)["can_end_turn"] is False

    first = _running_watch(lab, argv, env)
    until(lambda: _watch_status(owner, receipt), lambda status: status["can_end_turn"],
          description="active receiver was not seen")
    assert _status(owner, receipt)["notification"]["can_end_turn"] is False
    assert _watch_result(lab, argv, env)["state"] == "watch_already_running"
    first.kill()
    first.communicate(timeout=5)
    assert first.returncode != 0 and _watch_lease_is_free(lab, ticket)
    assert _watch_status(owner, receipt)["can_end_turn"] is False
    next_job = _running_watch(lab, argv, env)
    with closing(State(lab.root)) as state, state.write() as db:
        notifications.set_subscription_state(db, ticket, "paused")
    assert _output(next_job)["state"] == "watch_paused" and _watch_lease_is_free(lab, ticket)
    assert _watch_status(owner, receipt)["state"] == "paused"
    with closing(State(lab.root)) as state, state.write() as db:
        notifications.set_subscription_state(db, ticket, "active")
    resumed = _running_watch(lab, argv, env)
    lab.peers.release("kimi", "finish")
    assert _output(resumed)["event"] == "completed" and _watch_lease_is_free(lab, ticket)


@pytest.mark.parametrize("server_exit", ["eof", "kill"])
def test_agy_watch_is_bounded_by_its_original_mcp_service(lab, host, server_exit):
    owner = _serve(lab, host)
    receipt = _start(lab, owner)
    argv = _command(receipt)
    child = _running_watch(lab, argv, host("101", ORIGIN))
    until(lambda: _watch_status(owner, receipt), lambda status: status["can_end_turn"],
          description="watch did not finish binding to its origin")
    if server_exit == "eof":
        assert owner.close() == 0
    else:
        assert owner.kill() != 0
    ended = _output(child)
    assert ended["state"] == "watch_origin_closed" or ended.get("event") == "observation_ended", ended
    assert ended["ref"]["operation_id"] == receipt["operation_id"]
    assert _watch_lease_is_free(lab, argv[-1])
    assert _watch_result(lab, argv, host("101", ORIGIN))["state"] == "watch_binding_unverified"


def test_agy_watch_reconciles_write_without_receipt_and_only_consumes_a_complete_original_read(lab, host):
    owner = _serve(lab, host, TEST_AGY_INTERRUPTED_READ="1")
    receipt = _start(lab, owner)
    argv, env = _command(receipt), host("101", ORIGIN)
    lab.peers.release("kimi", "finish")
    interrupted = lab.cli(*argv[1:], env={**env, "TEST_AGY_INTERRUPTED_WRITE": "1"})
    assert interrupted.returncode == 27 and interrupted.stderr == ""
    event = json.loads(interrupted.stdout)
    assert event["event"] == "completed"
    read = event["read"]["arguments"]
    [row] = db_read(lab, "SELECT state,delivery_json,consumption_json FROM v026_delivery")
    assert row == ("claimed", None, None)
    assert _watch_lease_is_free(lab, argv[-1])
    assert _watch_result(lab, argv, env)["state"] == "delivery_unknown"
    owner.begin_call("wait", rpc_id="partial-read", **read)
    until(lambda: db_read(lab, "SELECT 1 FROM call_audit WHERE rpc_id_json=? AND published_seq IS NOT NULL",
                          ('"partial-read"',)), bool, description="partial read was not recorded")
    assert db_read(lab, "SELECT state,consumption_json FROM v026_delivery") == [("delivery_unknown", None)]
    exact = owner.call("wait", **read)
    assert exact["delivery_state"] == "delivery_unknown" and exact["ref"] == event["ref"]
    until(lambda: db_read(lab, "SELECT state FROM v026_delivery"),
          lambda value: value == [("consumed",)], description="full notification read was not recorded")


def test_agy_watch_cancel_records_original_native_terminal_and_releases_lease(lab, host):
    startup, session = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, {"gate": "cancel"},
                           {"recv": {"method": "session/cancel", "params": {"sessionId": session}}},
                           {"send": {"jsonrpc": "2.0", "result": {"stopReason": "cancelled"}}, "reply_to": "first-prompt"}])
    owner = _serve(lab, host)
    receipt = owner.dispatch("kimi", key="native-cancel")
    argv = _command(receipt)
    lab.peers.wait_gate("kimi", "cancel")
    child = _running_watch(lab, argv, host("101", ORIGIN))
    lab.peers.release("kimi", "cancel")
    result = owner.call("cancel", task_id=receipt["task_id"])
    assert result.get("code") is None, result
    event = _output(child)
    assert event["ref"]["operation_id"] == receipt["operation_id"] and event["prompt_terminal"] is True
    assert event["stop_reason"] == "cancelled" and event["final"] is False
    assert _watch_lease_is_free(lab, argv[-1])



def test_agy_followup_pins_its_operation_and_the_same_original_session(lab, host):
    startup, session = prefix(lab, "kimi")
    next_prompt = {"recv": {"method": "session/prompt", "params": {"sessionId": session}}, "capture_id": "next"}
    lab.peers.plan("kimi", [*startup, *terminal_steps(session, "first")])
    lab.peers.plan("kimi", [*startup_steps("kimi", lab.workspace, session_id=session, resume=True),
                           next_prompt, *terminal_steps(session, "second", binding="next")], connection=2)
    owner = _serve(lab, host, session=ORIGIN)
    first = owner.dispatch("kimi", key="agy-first")
    native_env = host("101", ORIGIN)
    wrong = _watch_result(lab, _command(first), host("101", OTHER))
    assert wrong["state"] == "watch_binding_unverified"
    done = _watch_result(lab, _command(first), native_env)
    assert owner.call("wait", **done["read"]["arguments"])["ref"] == done["ref"]
    until(lambda: details(owner, first["task_id"], "resource"),
          lambda value: value.get("retirement", {}).get("state") == "closed", description="first turn did not retire")
    args = {"task_id": first["task_id"], "instruction": "offline next", "request_key": "agy-followup"}
    second = owner.call("followup", **args)
    argv = _command(second)
    assert second["operation_id"] != first["operation_id"] and argv[-1] != first["notification"]["ticket"]
    assert owner.call("followup", **args)["notification"]["ticket"] == argv[-1]
    assert _watch_result(lab, argv, host("101", OTHER))["state"] == "watch_binding_unverified"
    assert _subscription(lab, argv[-1]) == ("pending_binding", "pending", None)
    next_done = _watch_result(lab, argv, native_env)
    assert next_done["ref"]["operation_id"] == second["operation_id"]
    assert owner.call("wait", **next_done["read"]["arguments"])["ref"] == next_done["ref"]


def test_two_conversations_can_close_and_rehang_on_one_unidentified_connection(lab, host):
    owner = _serve(lab, host)
    first = _start(lab, owner, gate="first")
    second = _start(lab, owner, key="disjoint-conversation", gate="second", connection=2)
    first_argv, second_argv = _command(first), _command(second)
    first_job = _running_watch(lab, first_argv, host("101", ORIGIN))
    second_job = _running_watch(lab, second_argv, host("101", OTHER))
    for receipt in (first, second):
        until(lambda: _watch_status(owner, receipt), lambda status: status["can_end_turn"],
              description="parallel conversation did not bind")
    lab.peers.release("kimi", "first")
    first_event = _output(first_job)
    first_read = first_event["read"]["arguments"]
    assert owner.call("wait", **first_read)["ref"] == first_event["ref"]
    until(lambda: _watch_status(owner, first), lambda status: status["state"] == "closed",
          description="first conversation could not close")
    assert _watch_status(owner, second)["can_end_turn"] is True

    second_job.kill()
    second_job.communicate(timeout=5)
    assert _watch_status(owner, second)["can_end_turn"] is False
    assert _watch_result(lab, second_argv, host("101", ORIGIN))["state"] == "watch_binding_unverified"
    second_job = _running_watch(lab, second_argv, host("101", OTHER))
    lab.peers.release("kimi", "second", connection=2)
    second_event = _output(second_job)
    second_read = second_event["read"]["arguments"]
    reused_key = second_read["notification_id"].partition(".")[2]
    wrong_read = _public_id(first_read["notification_id"]) + "." + reused_key
    assert owner.call("wait", notification_id=wrong_read, seconds=0)["code"] == "binding_mismatch"
    assert owner.call("wait", **second_read)["ref"] == second_event["ref"]
    until(lambda: _watch_status(owner, second), lambda status: status["state"] == "closed",
          description="second conversation could not close")


def test_agy_does_not_report_an_expired_lease_held_by_a_live_process(tmp_path):
    with closing(State(tmp_path / "state")) as state:
        with watch._lease(state, "ticket", expiry=watch.monotonic() - 1) as owner:
            assert owner and not watch.agy.watch_alive(state.root, "ticket")


def test_agy_receipt_quotes_its_stable_command_arguments():
    from chancery.hosts.agy import receipt

    command = "test install/it's bin/chancery"
    root = "test state/$UNEXPANDED;state"
    original = {"task_id": "task", "operation_id": "operation"}
    row = {"ticket": "test-ticket", "state": "pending_binding"}
    result = receipt(original, row, command, root, ["completed"])
    assert _command({"notification": result}) == [command, "hook", "watch", "--state-dir", root, "--ticket", "test-ticket"]



def test_watch_reports_budget_error_using_the_original_receipt(monkeypatch, tmp_path):
    class BudgetError(ValueError):
        pass

    def exceeds_budget(*args, **kwargs):
        raise BudgetError

    monkeypatch.setattr(render, "NotificationBudgetError", BudgetError, raising=False)
    monkeypatch.setattr(watch, "_next", exceeds_budget)
    output = BytesIO()
    with closing(State(tmp_path / "state")) as state:
        assert watch._observe(state, "ticket", None, output, host="agy", deadline=watch.monotonic() + 3,
                              origin_alive=lambda: True) == 0
    assert json.loads(output.getvalue())["state"] == "notification_frame_budget"
