"""Exercise ticket-watch transaction boundaries and lease identity errors."""

from collections import Counter
from contextlib import ExitStack, closing
from dataclasses import asdict, replace
import errno
import fcntl
from hashlib import sha256
from io import BytesIO
import json
import sqlite3
from threading import Event
from time import monotonic, sleep
from uuid import uuid4

import pytest

from chancery.common import dumps
from chancery.hosts import agy, modeb, modeb_watch
from chancery.hosts.render import WATCH_REHANG
from chancery.state import UnsafeStatePath, generation
from chancery.state.modeb_locks import LeaseBusy
from chancery.state.modeb_store import AuditCall, ModeBError, ModeBState, RecipientProof, Subscription
from tests.unit.test_modeb_hosts import _reserve, _result, _terminal, state as state


OWNER = {"pid": 101, "scope": "fixture", "birth": "fixture"}
SESSION = "fixture-session"
ENV = {var: SESSION for var in ("ANTIGRAVITY_CONVERSATION_ID", "KIMI_CODE_SESSION_ID", "DSH_SESSION_ID")}


def _pending_ticket(state, op, host, origin=None):
    invocation = uuid4().hex
    context = (dumps({"owner": dumps(OWNER, sort_keys=True), "lease": asdict(origin.identity),
                      "claim_sha256": sha256(b"proof").hexdigest()})
               if origin is not None else None)
    with state.write() as tx:
        tx.insert_call_audit(AuditCall(invocation, "origin", "dispatch", ref=op, identity={"host": host}))
        ticket = state.notification_store.subscribe(tx, Subscription(
            op, invocation, "origin", host, uuid4().hex, "pending", context=context,
        ))
        tx.publish_call_audit(invocation, {"v": 1, "flushed": True, "bytes_written": 50, "frame_bytes": 50})
    return ticket


@pytest.mark.parametrize("host", ["agy", "kimi", "dsh"])
def test_watch_retries_busy_binding_listen_claim_receipt_and_cleanup(state, host, monkeypatch):
    monkeypatch.setattr(agy, "native_owner", lambda: OWNER)
    op = _terminal(state, host, answer=None)
    attempts = Counter()
    write, write_retry = state.write, modeb_watch._write_retry

    def contended(state, action, *args, **options):
        def open_write(**kwargs):
            phase = action.__name__
            attempts[phase] += 1
            if attempts[phase] == 1:
                raise ModeBError("busy", "local writer is busy")
            if attempts[phase] == 2:
                raise _sqlite_busy()
            return write(**kwargs)
        with monkeypatch.context() as patch:
            patch.setattr(state, "write", open_write)
            return write_retry(state, action, *args, **options)

    monkeypatch.setattr(modeb_watch, "_write_retry", contended)
    with ExitStack() as held:
        origin = held.enter_context(state.leases.try_acquire("host", "agy-origin:origin")) if host == "agy" else None
        ticket = _pending_ticket(state, op, host, origin)
        out = BytesIO()
        assert modeb_watch.run(state, ticket, "proof", out, started=monotonic(), environ=ENV) == 0
        [wire] = out.getvalue().splitlines()
        assert json.loads(wire)["event"] == "completed"
        assert _result(state, ticket)["completed"][0] == "host_received"
        expected = ["bind", "reserve", "save"] + (["listen", "unlisten"] if host == "agy" else [])
        assert attempts == dict.fromkeys(expected, 3) | {"record_observation": 4}
        with state.read() as db:
            assert db.execute("SELECT count(*) FROM call_audit WHERE tool='watch_delivery'").fetchone()[0] == 1


def test_shutdown_after_claim_commit_does_not_write_stdout_event(state, monkeypatch):
    monkeypatch.setattr(agy, "native_owner", lambda: OWNER)
    write_retry = modeb_watch._write_retry
    op = _terminal(state, "shutdown-after-claim", answer=None)
    with state.leases.try_acquire("host", "agy-origin:origin") as origin:
        ticket = _pending_ticket(state, op, "agy", origin)

        def shutdown_after_claim(state, action, *args, **kwargs):
            result = write_retry(state, action, *args, **kwargs)
            if action.__name__ == "reserve" and result is not None:
                origin.release()
            return result

        monkeypatch.setattr(modeb_watch, "_write_retry", shutdown_after_claim)
        out = BytesIO()
        assert modeb_watch.run(state, ticket, "proof", out, started=monotonic(), environ=ENV) == 0
        [wire] = out.getvalue().splitlines()
        assert json.loads(wire)["state"] == "watch_origin_closed"
        assert _result(state, ticket)["completed"][0] == "not_sent"


@pytest.mark.parametrize("outcome", ["completed", "watch_origin_closed", "delivery_unknown", "programming_error"])
def test_cleanup_failure_preserves_watch_outcome(state, monkeypatch, outcome):
    monkeypatch.setattr(agy, "native_owner", lambda: OWNER)
    write_retry = modeb_watch._write_retry
    op = _terminal(state, "cleanup-failed", answer=None)
    with state.leases.try_acquire("host", "agy-origin:origin") as origin:
        ticket = _pending_ticket(state, op, "agy", origin)
        if outcome == "watch_origin_closed":
            rows = modeb_watch._rows

            def close_origin(*args):
                origin.release()
                return rows(*args)

            monkeypatch.setattr(modeb_watch, "_rows", close_origin)
        elif outcome == "delivery_unknown":
            row, _ = modeb_watch._bind(state, ticket, "proof", ENV)
            notice = _result(state, ticket)["completed"][2]
            recipient = RecipientProof("agy", "origin", SESSION, row["context"])
            with state.leases.try_acquire("host", f"delivery:{notice}") as lease, state.write() as tx:
                assert state.notification_store.claim_delivery(tx, notice, recipient, lease=lease) is not None

        def busy_cleanup(state, action, *args, **kwargs):
            if action.__name__ == "unlisten":
                if outcome == "programming_error":
                    raise TypeError("invalid cleanup arguments")
                raise ModeBError("busy", "writer remained busy during cleanup")
            return write_retry(state, action, *args, **kwargs)

        monkeypatch.setattr(modeb_watch, "_write_retry", busy_cleanup)
        out = BytesIO()
        if outcome == "programming_error":
            with pytest.raises(TypeError, match="invalid cleanup arguments"):
                modeb_watch.run(state, ticket, "proof", out, started=monotonic(), environ=ENV)
        else:
            assert modeb_watch.run(state, ticket, "proof", out, started=monotonic(), environ=ENV) == 0
            [wire] = out.getvalue().splitlines()
            assert json.loads(wire)["event" if outcome == "completed" else "state"] == outcome
        with state.leases.try_acquire("host", f"watch:{ticket}") as lease:
            assert lease is not None


@pytest.mark.parametrize("resource", ["sqlite", "registry"])
def test_sustained_contention_reports_watch_unavailable(state, resource, monkeypatch):
    monkeypatch.setattr(modeb_watch, "RECEIPT_SECONDS", .18)
    monkeypatch.setitem(modeb_watch.WATCH_SECONDS, "kimi", .3)
    op = _reserve(state, resource)
    ticket = _pending_ticket(state, op, "kimi")
    with state.leases.try_acquire("host", "fixture-contender"), ExitStack() as held:
        if resource == "registry":
            lock = held.enter_context(state.leases.registry_path.open("r+b"))
            fcntl.flock(lock, fcntl.LOCK_EX)
        else:
            db = held.enter_context(closing(sqlite3.connect(state.db_path, isolation_level=None)))
            db.execute("BEGIN IMMEDIATE")
        out = BytesIO()
        assert modeb_watch.run_ticket(state.root, ticket, out, environ=ENV) == 0
        frame = json.loads(out.getvalue())
        assert frame["state"] == "watch_unavailable" and frame["hint"] == WATCH_REHANG
    with state.read() as db:
        assert db.execute("SELECT state FROM subscription WHERE ticket=?", (ticket,)).fetchone()[0] == "pending_binding"


def test_startup_maintenance_contention_remains_recoverable(tmp_path, monkeypatch):
    root = tmp_path / "state"
    ModeBState.initialize(root).close()
    monkeypatch.setattr(modeb_watch, "RECEIPT_SECONDS", .08)
    with (root / "locks" / "maintenance.lock").open("r+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        output = BytesIO()
        assert modeb_watch.run_ticket(root, "fixture", output, environ=ENV) == 0
    assert json.loads(output.getvalue())["state"] == "watch_unavailable"


def test_watch_propagates_permanent_state_error_during_observation(state, monkeypatch):
    ticket = _pending_ticket(state, _reserve(state, "unsafe-observation"), "kimi")

    def reject(*_):
        raise UnsafeStatePath("Unsafe watch state path")

    monkeypatch.setattr(modeb_watch, "_rows", reject)
    output = BytesIO()
    with pytest.raises(UnsafeStatePath, match="Unsafe watch state path"):
        modeb_watch.run_ticket(state.root, ticket, output, environ=ENV)
    assert not output.getvalue()
    with state.read() as db:
        binding = json.loads(db.execute("SELECT binding FROM subscription WHERE ticket=?", (ticket,)).fetchone()[0])
        assert binding["watch_loss_count"] == 1 and binding["watch_last_loss"]["reason"] == "watch_interrupted"


def _sqlite_busy():
    exc = sqlite3.OperationalError("database is locked")
    exc.sqlite_errorcode = sqlite3.SQLITE_BUSY
    return exc


def test_expired_watch_retries_one_busy_observation_and_reports_timeout(state, monkeypatch):
    ticket = _pending_ticket(state, _reserve(state, "expired"), "kimi")
    rows = modeb_watch._rows
    reads = 0

    def busy_once(*args):
        nonlocal reads
        reads += 1
        if reads == 1:
            raise _sqlite_busy()
        return rows(*args)

    monkeypatch.setattr(modeb_watch, "_rows", busy_once)
    output = BytesIO()
    started = monotonic() - modeb_watch.WATCH_SECONDS["kimi"]
    assert modeb_watch.run(state, ticket, "", output, started=started, environ=ENV) == 0
    assert reads == 2 and json.loads(output.getvalue())["state"] == "no_new_event"


@pytest.mark.parametrize("resource", ["sqlite", "lease"])
def test_watch_delivers_selected_event_when_claim_retries_cross_deadline(state, monkeypatch, resource):
    ticket = _pending_ticket(state, _terminal(state, "edge", answer=None), "kimi")
    bound, _ = modeb_watch._bind(state, ticket, "", ENV)
    deadline = monotonic()
    # The observer makes its delivery decision just before the deadline.
    # The retry helper sees the deadline pass when it handles the first error.
    monkeypatch.setattr(modeb_watch, "monotonic", lambda: deadline - .001)
    attempts = 0

    def fail_once(action, error):
        def attempt(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise error
            return action(*args, **kwargs)
        return attempt

    if resource == "lease":
        monkeypatch.setattr(state.leases, "try_acquire",
                            fail_once(state.leases.try_acquire, LeaseBusy("fixture lease busy")))
    else:
        monkeypatch.setattr(state, "write", fail_once(state.write, _sqlite_busy()))
    output = BytesIO()
    assert modeb_watch._observe(state, bound, output, Event(), deadline, None)[0] == 0
    assert attempts >= 2 and json.loads(output.getvalue())["event"] == "completed"


def test_agy_binding_reports_missing_conversation_and_closed_unbound_has_no_terminal_fields(state, monkeypatch):
    monkeypatch.setattr(agy, "native_owner", lambda: OWNER)
    with state.leases.try_acquire("host", "agy-origin:origin") as origin:
        ticket = _pending_ticket(state, _reserve(state, "agy-incomplete"), "agy", origin)
        output = BytesIO()
        assert modeb_watch.run(state, ticket, "proof", output, started=monotonic(), environ={}) == 0
        frame = json.loads(output.getvalue())
        assert (frame["state"], frame["reason"]) == ("watch_binding_unverified", "agy_conversation_unverified")
        with state.write() as tx:
            tx._db.execute("UPDATE subscription SET state='closed' WHERE ticket=?", (ticket,))
        output = BytesIO()
        assert modeb_watch.run(state, ticket, "proof", output, started=monotonic(), environ=ENV) == 0
        frame = json.loads(output.getvalue())
        assert frame["state"] == "watch_closed"
        assert not {"ref", "prompt_terminal", "final"} & frame.keys()


def test_agy_rejects_malformed_owner_without_probing(monkeypatch):
    def unexpected(*_):
        pytest.fail("Malformed owner reached the native proof")

    monkeypatch.setattr(agy, "matches_owner", unexpected)
    row = {"level": "session", "session": SESSION}
    assert not modeb._agy_owner_matches(row, {"owner": OWNER, "configured_session": SESSION})


def test_lease_io_error_is_unavailable_and_cannot_authorize_delivery(state, monkeypatch):
    monkeypatch.setattr(agy, "native_owner", lambda: OWNER)
    rows = modeb_watch._rows
    op = _terminal(state, "bad-probe", answer=None)
    with state.leases.try_acquire("host", "agy-origin:origin") as origin:
        ticket = _pending_ticket(state, op, "agy", origin)

        def fail(*_):
            raise OSError(errno.EIO, "lease could not be verified")

        def break_probe(*args):
            found = rows(*args)
            monkeypatch.setattr(state.leases, "host_lease_matches", fail)
            return found

        monkeypatch.setattr(modeb_watch, "_rows", break_probe)
        out = BytesIO()
        assert modeb_watch.run(state, ticket, "proof", out, started=monotonic(), environ=ENV) == 0
        frame = json.loads(out.getvalue())
        assert frame["state"] == "watch_unavailable" and frame["hint"] == WATCH_REHANG
        assert frame["ref"]["operation_id"] == op.operation_id
        assert _result(state, ticket)["completed"][0] == "pending"


def test_modeb_ticket_open_reserves_registry_budget_after_slow_classification(state, monkeypatch):
    classify = generation._classify_for_open

    def slow(*args):
        result = classify(*args)
        sleep(.05)
        return result

    def inspect(opened, *_args, **_kwargs):
        assert modeb_watch.RECEIPT_SECONDS / 2 < opened.leases._timeout <= modeb_watch.RECEIPT_SECONDS
        return 42

    monkeypatch.setattr(generation, "_classify_for_open", slow)
    monkeypatch.setattr(modeb_watch, "run", inspect)
    assert modeb_watch.run_ticket(state.root, "fixture", BytesIO(), environ=ENV) == 42


@pytest.mark.parametrize("host", ["kimi", "dsh"])
def test_modeb_watch_timeout_hints_rehang_for_other_native_hosts(state, host, monkeypatch):
    monkeypatch.setitem(modeb_watch.WATCH_SECONDS, host, .08)
    ticket = _pending_ticket(state, _reserve(state, host), host)
    out = BytesIO()
    assert modeb_watch.run(state, ticket, "", out, started=monotonic(), environ=ENV) == 0
    frame = json.loads(out.getvalue())
    assert frame["state"] == "no_new_event" and frame["hint"] == WATCH_REHANG
    with state.leases.try_acquire("host", f"watch:{ticket}") as lease:
        assert lease is not None
    with state.read() as db:
        binding = json.loads(db.execute("SELECT binding FROM subscription WHERE ticket=?", (ticket,)).fetchone()[0])
        assert binding["watch_loss_count"] == 0 and binding["watch_timeout_count"] == 1


def test_host_probe_rejects_an_old_lease_even_if_reaping_its_file(state):
    key = "agy-origin:origin"
    with state.leases.try_acquire("host", key) as lease:
        identity = lease.identity
        with state.leases.registry_path.open("r+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            assert state.host_lease_matches(key, identity)
            assert not state.host_lease_matches(key, replace(identity, token="1" * 32))
            lease.release(defer_cleanup=True)
            assert not state.host_lease_matches(key, identity)
    # Read-only shared inspectors must not look like a live exclusive owner
    # or prevent a reaper/new holder from reclaiming the unlocked inode.
    path = state.leases._path("host", key)
    with path.open("rb") as probe:
        fcntl.flock(probe, fcntl.LOCK_SH)
        assert state.leases.reap() == 1
        with state.leases.try_acquire("host", key) as replacement:
            assert not state.host_lease_matches(key, identity)
            assert state.host_lease_matches(key, replacement.identity)
