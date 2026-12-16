"""The storage-independent parts of the native watch and scheduled check."""

import json
import shlex

import pytest

from chancery.hosts.render import pending_watch_receipt, scheduled_check_reply
from chancery.hosts.watch_identity import WatchIdentity, collect_identity


REF = {"task_id": "task-1", "operation_id": "op-1", "turn_id": "turn-1"}
TICKET = "synthetic-watch-ticket"


@pytest.mark.parametrize(("host", "environ", "session"), [
    ("kimi", {"KIMI_CODE_SESSION_ID": "session_k1", "DSH_SESSION_ID": "inherited"}, "session_k1"),
    ("dsh", {"DSH_SESSION_ID": "session:d1", "KIMI_CODE_SESSION_ID": "inherited"}, "session:d1"),
    ("kimi", {"DSH_SESSION_ID": "inherited", "PWD": "/example/workspace"}, None),
    ("kimi", {"KIMI_CODE_SESSION_ID": "bad\nsession"}, None),
])
def test_native_watch_uses_only_the_registered_hosts_session_variable(host, environ, session):
    identity = collect_identity(host, environ)
    assert identity == WatchIdentity(host, session)
    assert identity.binding_level == ("session" if session else "ticket_only")
    assert identity.proof() == {"host": host, "host_session": session}


def test_cli_ticket_without_state_does_not_wait_for_hook_stdin(lab):
    child = lab.start(lab.command, "hook", "watch", "--state-dir", lab.root, "--ticket", TICKET)
    assert child.wait(timeout=5) == 1
    assert not child.stdin.closed
    output = child.stdout.read()
    assert child.stderr.read() == b""
    assert json.loads(output)["state"] == "notification_unavailable"
    assert TICKET.encode() not in output
    assert not lab.root.exists()


@pytest.mark.parametrize(("host", "tool"), [("kimi", "Bash"), ("dsh", "bash")])
def test_pending_watch_receipt_carries_one_exact_background_command(host, tool):
    command = "/example/isolated installation/bin/chancery"
    state_dir = "/example/isolated 'state'"
    receipt = pending_watch_receipt(REF, host=host, command=command, state_dir=state_dir, ticket=TICKET,
                                    events=["needs_interaction", "completed"])
    assert receipt["mode"] == "event_wake" and receipt["state"] == "pending_binding"
    assert receipt["bound"] is False and receipt["can_end_turn"] is False
    assert receipt["ticket"] == TICKET
    assert "后台任务启动后即可结束本轮" in receipt["hint"]
    assert receipt["read"] == {"tool": "wait", "arguments": {"tasks": [REF], "seconds": 0}}
    assert receipt["events"] == ["needs_interaction", "completed"]
    assert receipt["host_action"]["tool"] == tool
    args = receipt["host_action"]["arguments"]
    assert args["run_in_background"] is True
    argv = [command, "hook", "watch", "--state-dir", state_dir, "--ticket", TICKET]
    if host == "kimi":
        assert args["timeout"] == 600
        assert shlex.split(args["command"]) == argv
    else:
        prefix, line = args["command"].splitlines()
        assert len(prefix) > 120 and prefix.startswith("# ")
        assert all(value not in prefix for value in (command, state_dir, TICKET))
        assert shlex.split(line) == ["exec", *argv]
        assert "timeout" not in args


@pytest.mark.parametrize(("running", "state", "interval", "register_next"), [
    (True, "active", 30, True),
    (False, "active", 30, False),
    (False, "consumed", 30, False),
    (True, "paused", 30, False),
    (True, "closed", 30, False),
    (True, "registration_failed", 30, False),
    (True, "pending_binding", 30, False),
    (True, "active", None, False),
    (True, "active", 0, False),
])
def test_scheduled_check_renders_when_the_next_one_shot_may_be_registered(running, state, interval, register_next):
    body = {"notification_id": "notification-1", "ref": REF}
    reply = scheduled_check_reply(body, operation_running=running, subscription_state=state, interval_seconds=interval)
    schedule = reply.pop("scheduled_check")
    assert reply == body
    assert schedule.pop("allow_reschedule") is register_next
    assert schedule == ({"interval_seconds": interval} if register_next else {})
