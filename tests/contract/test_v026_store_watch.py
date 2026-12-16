"""Temporary SQLite contention leaves the original host watch waiting."""

from contextlib import closing
import json
import sqlite3
from textwrap import dedent
from time import monotonic, sleep
from uuid import uuid4

import pytest

from fixtures.hosts.interaction_wire import prefix, terminal_steps
from tests.contract.mcp_cases import accepted, chunk, db_read, eventually
from tests.contract.test_v025_hosts import ClaudeHooks
from tests.contract.test_v026_native_watch import _subscription, _watch_argv, _watch_env
from tests.contract.test_v026_store_contention import writer_lock
from tests.contract.v024_cases import connect, dispatch_args
from tests.unit.codex_service_cases import child_probe


def _busy_writer_witness(marker):
    return dedent(f"""
        from contextlib import ExitStack, contextmanager
        from pathlib import Path
        import sqlite3
        from threading import local
        from chancery.hosts import write_busy
        from chancery.state.modeb_store import ModeBError, ModeBState

        scope = local()
        write = ModeBState.write

        @contextmanager
        def observe_sqlite_write():
            prior = getattr(scope, "active", False)
            scope.active = True
            try:
                yield
            finally:
                scope.active = prior

        @contextmanager
        def write_with_witness(self, **options):
            with ExitStack() as transaction:
                try:
                    tx = transaction.enter_context(write(self, **options))
                except (sqlite3.OperationalError, ModeBError) as exc:
                    busy = exc.code == "busy" if isinstance(exc, ModeBError) else write_busy(exc)
                    if getattr(scope, "active", False) and busy:
                        Path({str(marker)!r}).touch()
                    raise
                yield tx

        ModeBState.write = write_with_witness
    """)


def test_claude_watch_keeps_pending_progress_through_writer_timeout(lab):
    hooks = ClaudeHooks(lab)
    session = str(uuid4())
    startup, native = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, chunk("kimi", native, "Original activity"), {"gate": "finish"},
                            *terminal_steps(native, "Original finished")])
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    args = dispatch_args(lab, "kimi", "busy-host-watch", progress_interval_seconds=300)
    reply, payload = hooks.call(mcp, "dispatch", args, session, "toolu_r8_wake_pending")
    receipt = accepted(reply, "kimi")
    lab.peers.wait_gate("kimi", "finish")
    scanning = lab.directory / "watch-scanning"
    pending = lab.directory / "progress-awaits-write"
    ready = lab.directory / "writer-ready"
    busy = lab.directory / "progress-write-busy"
    lab.env.update(child_probe(lab, _busy_writer_witness(busy) + dedent(f"""
        from time import monotonic, sleep
        from chancery.hosts import wake_plan

        due_events = wake_plan._due_events
        refresh = wake_plan.refresh_progress
        scanning = Path({str(scanning)!r})
        pending = Path({str(pending)!r})
        ready = Path({str(ready)!r})

        def before_claim(*args, **kwargs):
            events = due_events(*args, **kwargs)
            if not scanning.exists():
                scanning.touch()
            if not pending.exists() and any(key == "progress" for key, _, _ in events):
                pending.touch()
                deadline = monotonic() + 10
                while not ready.exists():
                    assert monotonic() < deadline
                    sleep(.005)
            return events

        def refresh_with_witness(*args, **kwargs):
            with observe_sqlite_write():
                return refresh(*args, **kwargs)

        wake_plan._due_events = before_claim
        wake_plan.refresh_progress = refresh_with_witness
    """), name="host-claim-cut"))
    [watcher] = hooks.start_watch(payload)
    eventually(scanning.exists, bool)
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        db.execute("UPDATE operation SET accepted_us=accepted_us-301000000 WHERE operation_id=?",
                   (receipt["operation_id"],))
    eventually(pending.exists, bool)
    with writer_lock(lab) as start:
        ready.touch()
        eventually(busy.exists, bool, timeout=4)
        sleep(max(0, 1.5 - (monotonic() - start)))
        print(f"held_seconds={monotonic() - start:.3f} watch_exit={watcher.poll()}", flush=True)
        assert watcher.poll() is None, "the Claude watch returned while its original task was still running"
        assert not db_read(lab, """
            SELECT 1 FROM delivery d JOIN operation o ON o.id=d.op
            WHERE o.operation_id=? AND d.event_key='progress'
        """, (receipt["operation_id"],))
    [progress] = hooks.deliveries([watcher])
    assert progress["event"] == "progress" and progress["ref"]["operation_id"] == receipt["operation_id"]
    next_watch = hooks.start_watch({"hook_event_name": "Stop", "session_id": session, "cwd": str(lab.workspace)})
    lab.peers.release("kimi", "finish")
    [notice] = hooks.deliveries(next_watch)
    assert notice["event"] == "completed" and notice["ref"]["operation_id"] == receipt["operation_id"]
    assert len(lab.peers.received("kimi", method="session/prompt")) == 1
    assert mcp.close() == 0


@pytest.mark.parametrize(("host", "client", "provider", "hold_seconds"), [
    pytest.param("dsh", "dsh-mcp-client", "kimi", 5.6, id="dsh-dsh-mcp-client-kimi", marks=pytest.mark.full_only),
    pytest.param("kimi", "kimi-code", "dsh", 1.5, id="kimi-kimi-code-dsh"),
])
def test_native_background_watch_binds_after_writer_timeout(lab, host, client, provider, hold_seconds):
    startup, native = prefix(lab, provider)
    lab.peers.plan(provider, [*startup, {"gate": "finish"}, *terminal_steps(native, "Original finished")])
    mcp = lab.serve(client_name=client)
    receipt = accepted(mcp.dispatch(provider), provider)
    ticket = receipt["notification"]["ticket"]
    lab.peers.wait_gate(provider, "finish")
    binding = lab.directory / "watch-binding"
    busy = lab.directory / "watch-binding-busy"
    env = child_probe(lab, _busy_writer_witness(busy) + dedent(f"""
        from chancery.hosts import modeb_watch

        bind = modeb_watch._bind
        def before_binding(*args, **kwargs):
            Path({str(binding)!r}).touch()
            with observe_sqlite_write():
                return bind(*args, **kwargs)

        modeb_watch._bind = before_binding
    """), name="watch-binding-cut")
    session = f"offline-{host}-host"
    with writer_lock(lab) as start:
        read = lab.start(*_watch_argv(receipt), env=env | _watch_env(host, session))
        eventually(binding.exists, bool)
        eventually(busy.exists, bool, timeout=4)
        sleep(max(0, hold_seconds - (monotonic() - start)))
        print(f"{host}_held_seconds={monotonic() - start:.3f} watch_exit={read.poll()}", flush=True)
        assert read.poll() is None, f"the {host} watch returned while its original task was still running"
        assert _subscription(lab, ticket) == ("pending_binding", "pending", None)
    eventually(lambda: _subscription(lab, ticket), lambda row: row == ("active", "session", session))
    lab.peers.release(provider, "finish")
    stdout, stderr = read.communicate(timeout=12)
    assert read.returncode == 0 and stderr == b""
    event = json.loads(stdout)
    assert event["event"] == "completed" and event["ref"]["operation_id"] == receipt["operation_id"]
    assert mcp.call("wait", **event["read"]["arguments"])["ref"] == event["ref"]
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert mcp.close() == 0


def test_claude_watch_arms_after_writer_timeout(lab):
    hooks = ClaudeHooks(lab)
    session = str(uuid4())
    startup, native = prefix(lab, "kimi")
    lab.peers.plan("kimi", [*startup, {"gate": "finish"}, *terminal_steps(native, "Original finished")])
    mcp = connect(lab, "--claude-hook-wake", env={"CLAUDE_CODE_SESSION_ID": session})
    args = dispatch_args(lab, "kimi", "busy-claude-arm")
    reply, payload = hooks.call(mcp, "dispatch", args, session, "toolu_r8_wake_arm")
    receipt = accepted(reply, "kimi")
    lab.peers.wait_gate("kimi", "finish")
    eventually(lambda: db_read(lab, "SELECT published_seq FROM call_audit WHERE invocation_id=?",
                               (receipt["claude_wakeup"]["invocation_id"],)),
               lambda rows: rows and rows[0][0] is not None)

    binding = lab.directory / "claude-watch-binding"
    busy = lab.directory / "claude-watch-binding-busy"
    lab.env.update(child_probe(lab, _busy_writer_witness(busy) + dedent(f"""
        from chancery.hosts import modeb_claude

        verify = modeb_claude._record_watch

        def before_verifying(*args, **kwargs):
            Path({str(binding)!r}).touch()
            with observe_sqlite_write():
                return verify(*args, **kwargs)

        modeb_claude._record_watch = before_verifying
    """), name="claude-watch-binding-cut"))
    with writer_lock(lab) as start:
        [watcher] = hooks.start_watch(payload)
        eventually(binding.exists, bool)
        binding_started = monotonic()
        eventually(busy.exists, bool, timeout=4)
        sleep(max(0, 1.5 - (monotonic() - binding_started)))
        print(f"claude_arm_held_seconds={monotonic() - start:.3f} watch_exit={watcher.poll()}", flush=True)
        assert watcher.poll() is None, "the Claude hook abandoned binding before the writer became available"
    lab.peers.release("kimi", "finish")
    [notice] = hooks.deliveries([watcher])
    assert notice["event"] == "completed" and notice["ref"]["operation_id"] == receipt["operation_id"]
    assert mcp.close() == 0
