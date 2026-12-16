"""Wakeup, compatibility and final-read contracts for experiment one."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import errno
import os
from queue import Queue
import socket
import sqlite3
import stat
import subprocess
import sys
from threading import Event, Thread, current_thread
from time import monotonic
from uuid import uuid4

import pytest

from chancery.common import fingerprint
from chancery.hosts.codex_wire import host_context
from chancery.hosts.modeb import Broker
from chancery.native import Transport
from chancery.native import transport as native_transport
from chancery.native.transport import NativeError, encode
from chancery.state import changes
from chancery.state.modeb_audit import ModeBAuditLog, needs_persistence, pending_waits
from chancery.state.modeb_schema import read_meta
from chancery.state.modeb_store import ModeBState
from chancery.tasks.modeb import ModeBTaskService
from chancery.wakeup import WakePipe
from tests.unit.test_modeb_hosts import _call, _publish, _reserve, _subscribe


def deny(*_args):
    raise PermissionError("notification backend blocked in the fixture")


@pytest.fixture
def revision_root(tmp_path):
    with ModeBState.initialize(tmp_path / "state") as state:
        with state.write() as tx:
            tx.put_meta("collector", "config", {"v": 1, "enabled": False})
        yield state


@pytest.mark.parametrize("codex_enabled", [False, True])
def test_host_worker_start_failure_unsubscribes(revision_root, monkeypatch, codex_enabled):
    from chancery.hosts import modeb_codex

    monkeypatch.setattr(modeb_codex, "Wire", lambda _: type("Wire", (), {"context": {}})())
    broker = Broker(revision_root, {}, "fixture", command="chancery", state_dir=revision_root.root,
                    codex_enabled=codex_enabled)

    def fail():
        raise RuntimeError("injected worker start failure")

    monkeypatch.setattr(broker._observer._worker, "start", fail)
    with pytest.raises(RuntimeError, match="injected"):
        broker.start()
    assert broker._observer._unsubscribe is None
    assert broker._observer._wake.set not in revision_root.changes._host_callbacks
    broker.stop()


def test_writer_exit_sampler_preserves_its_deadline_between_wakes(revision_root, monkeypatch):
    service = ModeBTaskService(revision_root, {})
    calls = []
    monkeypatch.setattr(service, "_recheck_exited_writers", lambda: calls.append(True))
    assert service.sample_native(0) is None and not calls
    service.start_recovery()
    try:
        assert service.sample_native(1_000_000_000) == 3_000_000_000
        assert service.sample_native(1_100_000_000) == 3_000_000_000
        assert service.sample_native(2_900_000_000) == 3_000_000_000
        assert len(calls) == 1
        assert service.sample_native(3_000_000_000) == 5_000_000_000 and len(calls) == 2
    finally:
        service.close()


def child_commit(state, mode):
    code = """
import os, sqlite3, sys
from chancery.state.modeb_store import ModeBState
from chancery.state.changes import Changes
root, mode = sys.argv[1:]
if mode == 'without_hint':
    with sqlite3.connect(root + '/store/state.sqlite3') as db:
        db.execute("UPDATE state_meta SET value=? WHERE ns='collector' AND k='config'",
                   ('{"v":1,"enabled":true}',))
else:
    if mode == 'crash':
        Changes.publish = lambda self, **options: os._exit(23)
    with ModeBState.open(root) as state, state.write() as tx:
        tx.put_meta("collector", "config", {"v": 1, "enabled": True})
"""
    return subprocess.run([sys.executable, "-B", "-c", code, str(state.root), mode], timeout=4).returncode


@pytest.mark.parametrize("backend", ["unix_datagram", "compatibility_fifo", "compatibility_data_version"])
def test_commit_wakes_a_different_process_and_can_be_read(revision_root, monkeypatch, backend):
    state = revision_root
    if backend != "unix_datagram":
        monkeypatch.setattr(socket.socket, "bind", deny)
    if backend == "compatibility_data_version":
        monkeypatch.setattr(os, "mkfifo", deny)
    # Give the two explicit IPC paths no watchdog within the assertion window.
    monkeypatch.setattr(changes, "REVISION_RECHECK", .2 if backend == "compatibility_data_version" else 10)
    wake = Event()
    state.changes.subscribe(wake.set)
    if backend == "unix_datagram" and state.changes.backend != backend:
        pytest.skip("AF_UNIX bind is not permitted")
    assert state.changes.backend == backend
    if backend == "unix_datagram":
        assert stat.S_IMODE(state.changes._endpoint.stat().st_mode) == 0o600
    assert child_commit(state, "normal") == 0
    assert wake.wait(1)
    with state.read() as db:
        assert read_meta(db, "collector", "config")["enabled"] is True


@pytest.mark.parametrize("mode", ["without_hint", "crash"])
def test_watchdog_recovers_a_commit_without_any_hint(revision_root, monkeypatch, mode):
    state = revision_root
    monkeypatch.setattr(changes, "REVISION_RECHECK", .2)
    wake = Event()
    state.changes.subscribe(wake.set)
    assert child_commit(state, mode) == (23 if mode == "crash" else 0)
    assert wake.wait(1)
    with state.read() as db:
        assert read_meta(db, "collector", "config")["enabled"] is True


def head(value):
    return {"task_id": "probe", "operation_id": "operation", "turn_id": None, "provider": "kimi",
            "revision": str(value), "state": "failed" if value else "running",
            "in_flight": not value, "pending_requests": [], "prompt_terminal": value}


@pytest.mark.parametrize("action", ["commit", "stop", "deadline"])
def test_wait_reads_after_a_signal_or_deadline(revision_root, monkeypatch, action):
    state = revision_root
    armed = Event()
    read_count = 0

    def status(*args, **kwargs):
        nonlocal read_count
        read_count += 1
        with state.read() as db:
            value = read_meta(db, "collector", "config")["enabled"]
        if action == "deadline" and read_count == 1:
            armed.set()
            assert original_done.wait(1)
        return head(value)

    original_done = Event()
    routes = {"kimi": object()}
    now = monotonic()
    clock = [now]
    with closing(ModeBTaskService(state, {"agent_routes": routes}, clock=lambda: clock[0])) as tasks:
        monkeypatch.setattr(tasks.modeb_projection, "status", status)
        original = tasks._await_change

        def await_change(version, remaining):
            armed.set()
            return original(version, remaining)

        monkeypatch.setattr(tasks, "_await_change", await_change)
        with ThreadPoolExecutor(max_workers=1) as executor:
            reply = executor.submit(tasks.wait, None, task_id="probe", seconds=3)
            try:
                assert armed.wait(1)
                if action == "stop":
                    tasks.stop_observing()
                else:
                    with state.write() as tx:
                        tx.put_meta("collector", "config", {"v": 1, "enabled": True})
                    if action == "deadline":
                        clock[0] = now + 3
            finally:
                original_done.set()
            result = reply.result(timeout=1)
        assert read_count == 2
        assert not result["wait_timed_out"]
        assert result.get("observation_stopped", False) == (action == "stop")
        assert result["prompt_terminal"] == (action != "stop")


def test_audit_and_wait_lease_writes_leave_six_waits_blocked(revision_root, monkeypatch):
    state = revision_root
    # Exercise exact commit hints independently of legacy/lost-hint reconciliation.
    monkeypatch.setattr(changes, "REVISION_RECHECK", 10)
    armed = Queue()

    def status(*args, **kwargs):
        with state.read() as db:
            return head(read_meta(db, "collector", "config")["enabled"])

    host_notice = Event()
    ref = _reserve(state, "blocked-waits")
    thread, context = str(uuid4()), fingerprint(host_context(os.environ))
    _subscribe(state, ref, thread, context)
    with closing(ModeBTaskService(state, {})) as tasks:
        monkeypatch.setattr(tasks.modeb_projection, "status", status)
        state.changes.subscribe(host_notice.set, host=True)
        await_change = tasks._await_change

        def wait_for_change(version, remaining):
            armed.put(version)
            await_change(version, remaining)

        monkeypatch.setattr(tasks, "_await_change", wait_for_change)
        with ThreadPoolExecutor(max_workers=6) as pool:
            replies = [pool.submit(tasks.wait, None, task_id=ref.task_id, seconds=4) for _ in range(6)]
            try:
                version = tasks._change_version()
                assert [armed.get(timeout=2) for _ in replies] == [version] * 6
                log = ModeBAuditLog(state)
                status_call = _call(log, ref, thread, context)
                needs_persistence(status_call, "host_proof")
                _publish(log, status_call)
                assert tasks._change_version() == version

                with ModeBState.open(state.root) as peer:
                    peer_log = ModeBAuditLog(peer)
                    broker = Broker(peer, {}, peer_log.connection_id, command="chancery",
                                    state_dir=state.root, codex_enabled=True)
                    try:
                        wait_call = _call(peer_log, ref, thread, context, tool="wait", rpc=2)
                        broker.begin(wait_call, {"task_id": ref.task_id, "seconds": 4})
                        assert wait_call.host_wait_registered
                        assert host_notice.wait(1)
                        host_notice.clear()
                        _publish(peer_log, wait_call)
                        assert host_notice.wait(1)
                        with state.read() as db:
                            assert pending_waits(state, db, thread, context) == (set(), [])
                        assert tasks._change_version() == version
                        assert armed.empty() and all(not reply.done() for reply in replies)
                        with peer.write() as tx:
                            tx.put_meta("collector", "config", {"v": 1, "enabled": True})
                        assert all(reply.result(timeout=1)["prompt_terminal"] for reply in replies)
                    finally:
                        broker.stop()
            finally:
                tasks.stop_observing()


def test_native_shutdown_wakes_a_partial_write_and_collects_stderr_tail(tmp_path):
    stderr_written = Event()
    transport = Transport(
        [sys.executable, "-B", "-c",
         "import os, time; os.write(2,b'tail-without-newline'); os.read(0,1); print('{}',flush=True); time.sleep(20)"],
        str(tmp_path), os.environ, lambda raw, *_: stderr_written.set() if raw else None, write_timeout=5,
    )
    transport.start()
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            sending = executor.submit(transport.send, b"x" * (2 * 1024 * 1024))
            assert stderr_written.wait(2)
            # The child read one byte and still holds the full pipe open.
            assert not sending.done()
            transport.stop_writes()
            with pytest.raises(NativeError) as error:
                sending.result(timeout=1)
            assert error.value.write_status == "unknown"
    finally:
        summary = transport.shutdown(1)
    assert summary["stderr"]["tail"] == "tail-without-newline"
    assert not summary["stdout_reader_alive"] and not summary["stderr_reader_alive"]


def test_wait_connection_close_publishes_after_releasing_lease(revision_root):
    state = revision_root
    ref = _reserve(state, "lease-release")
    thread, context = str(uuid4()), fingerprint(host_context(os.environ))
    _subscribe(state, ref, thread, context)
    log = ModeBAuditLog(state)
    broker = Broker(state, {}, log.connection_id, command="chancery", state_dir=state.root, codex_enabled=True)
    call = _call(log, ref, thread, context, tool="wait")
    broker.begin(call, {"task_id": ref.task_id, "seconds": 1})
    lease = broker._lease
    assert lease is not None
    observed = []
    unsubscribe = state.changes.subscribe(
        lambda: observed.append(state.host_lease_matches(lease.key, lease.identity)), host=True,
    )
    try:
        broker.stop()
        broker.stop()
        assert observed == [False]
        with state.read() as db:
            assert pending_waits(state, db, thread, context) == (set(), [f"wait/{call.invocation_id}"])
    finally:
        unsubscribe()



def test_broken_notification_fifo_falls_back_to_database_revisions(revision_root, monkeypatch, caplog):
    state = revision_root
    monkeypatch.setattr(socket.socket, "bind", deny)
    monkeypatch.setattr(changes, "REVISION_RECHECK", .05)
    delivered = Event()
    state.changes.subscribe(delivered.set)
    fd, endpoint = state.changes._fifo, state.changes._endpoint
    read = os.read
    failed = Event()

    def broken_read(candidate, size):
        if current_thread() is state.changes._thread and candidate == fd:
            failed.set()
            raise OSError(errno.EIO, "injected FIFO failure")
        return read(candidate, size)

    monkeypatch.setattr(os, "read", broken_read)
    with closing(os.fdopen(os.open(endpoint, os.O_WRONLY | os.O_NONBLOCK), "wb")) as sender:
        sender.write(b"\0")
    assert failed.wait(1)
    with sqlite3.connect(state.db_path) as db:
        db.execute("UPDATE state_meta SET value=? WHERE ns='collector' AND k='config'",
                   ('{"v":1,"enabled":true}',))
    assert delivered.wait(1)
    assert state.changes.backend == "compatibility_data_version"
    assert "injected FIFO failure" in caplog.text and state.changes._thread.is_alive()
    assert state.changes._fifo is None and not endpoint.exists()


def test_registration_retries_if_another_listener_removes_the_directory(revision_root, monkeypatch):
    channel = revision_root.changes
    monkeypatch.setattr(socket.socket, "bind", deny)
    directory = channel._directory
    validate = channel._private_directory
    checks = []

    def raced(path):
        checks.append(path)
        if len(checks) == 1:
            path.rmdir()
        validate(path)

    monkeypatch.setattr(channel, "_private_directory", raced)
    channel.subscribe(lambda: None)
    assert checks[:2] == [directory, directory]
    assert channel.backend == "compatibility_fifo" and channel._endpoint.exists()


@pytest.mark.parametrize("phase", ["wake-pipe", "listener", "close-without-thread"])
def test_notification_resources_close_even_when_no_listener_starts(revision_root, monkeypatch, phase):
    channel = revision_root.changes
    monkeypatch.setattr(socket.socket, "bind", deny)
    descriptors, paths, readers = [], [], []
    register, version = channel._register, channel._data_version

    def track_registration():
        backend = register()
        descriptors.append(channel._fifo)
        paths.append(channel._endpoint)
        return backend

    def track_reader():
        revision = version()
        readers.append(channel._db)
        descriptors.append(channel._stop.reader)
        return revision

    monkeypatch.setattr(channel, "_register", track_registration)
    monkeypatch.setattr(channel, "_data_version", track_reader)
    if phase == "close-without-thread":
        channel._register()
        channel._stop = WakePipe()
        channel._data_version()
        channel.close()
    else:
        if phase == "wake-pipe":
            monkeypatch.setattr(changes, "WakePipe", deny)
        else:
            monkeypatch.setattr(Thread, "start", deny)
        with pytest.raises(PermissionError):
            channel.subscribe(lambda: None)
    assert channel._thread is channel._stop is channel._db is channel._fifo is channel._endpoint is None
    assert not channel._callbacks and all(not path.exists() for path in paths)
    for fd in descriptors:
        with pytest.raises(OSError, match="Bad file descriptor"):
            os.fstat(fd)
    for db in readers:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            db.execute("SELECT 1")


def test_tmp_alias_cannot_echo_the_local_revision(revision_root, tmp_path, monkeypatch):
    alias = tmp_path / "tmp-alias"
    alias.symlink_to("/tmp", target_is_directory=True)
    monkeypatch.setenv("TMPDIR", str(alias))
    with ModeBState.open(revision_root.root) as peer:
        channel = peer.changes
        assert len(channel._directories) == 1
        assert channel._directory.parent.samefile("/tmp")


def test_notification_generation_and_private_directory(revision_root, tmp_path, monkeypatch):
    state = revision_root
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    monkeypatch.setattr(socket.socket, "bind", deny)
    with ModeBState.open(state.root) as peer, ModeBState.open(state.root) as second:
        channel = peer.changes
        directory = channel._directory
        assert directory == second.changes._directory
        assert directory.parent == tmp_path and directory.name != changes.Changes(peer)._directory.name
        directory.mkdir(mode=0o700)
        directory.chmod(0o1700)
        with pytest.raises(PermissionError, match="Unsafe"):
            channel._private_directory(directory)
        directory.chmod(0o700)
        old, fresh = directory / "old.tmp", directory / "fresh.tmp"
        for path in (old, fresh):
            os.mkfifo(path, 0o600)
        os.utime(old, (0, 0))
        channel.subscribe(lambda: None)
        assert channel._endpoint.parent == directory and not old.exists() and fresh.exists()
        fresh.unlink()
    monkeypatch.setenv("TMPDIR", str(tmp_path / "absent"))
    with ModeBState.open(state.root) as peer:
        peer.changes.subscribe(lambda: None)
        assert peer.changes._endpoint.parent.parent == changes.Path("/tmp")


def test_wake_pipe_close_serializes_with_an_active_write(monkeypatch):
    pipe = WakePipe()
    reader = pipe.dup_reader()
    entered, release = Event(), Event()
    writes = []
    write = os.write

    def blocked_write(fd, data):
        if fd == pipe._writer:
            writes.append(fd)
            entered.set()
            assert release.wait(2)
        return write(fd, data)

    monkeypatch.setattr(os, "write", blocked_write)
    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            waking = executor.submit(pipe.wake)
            try:
                assert entered.wait(1)
                closing_pipe = executor.submit(pipe.close)
            finally:
                release.set()
            waking.result(timeout=1)
            closing_pipe.result(timeout=1)
        pipe.wake()
        pipe.close()
        assert len(writes) == 1 and os.read(reader, 2) == b"\0" and os.read(reader, 1) == b""
        with pytest.raises(OSError, match="closed"):
            pipe.dup_reader()
    finally:
        pipe.close()
        os.close(reader)


def test_config_read_keeps_transport_an_observer(tmp_path):
    transport = Transport([sys.executable, "-c", "import sys; sys.stdin.read()"], str(tmp_path), os.environ, lambda *_: None)
    transport.process_tracker = object()
    transport.start()
    try:
        transport.send(encode({"id": 1, "method": "config/read"}))
        assert not transport._may_have_native_writer
        transport.send(encode({"id": 2, "method": "thread/resume"}))
        assert transport._may_have_native_writer
    finally:
        transport.shutdown(1)


@pytest.mark.parametrize("phase", ["second-pipe", "stderr-thread"])
def test_native_start_failure_closes_wakes_and_refuses_send(tmp_path, monkeypatch, phase):
    transport = Transport([sys.executable, "-c", "import sys; sys.stdin.read()"], str(tmp_path), os.environ, lambda *_: None)
    pipes = []
    start_reader = transport._start_reader

    def make_pipe():
        if pipes and phase == "second-pipe":
            raise OSError("injected second pipe failure")
        pipe = WakePipe()
        pipes.append(pipe)
        return pipe

    def fail_reader(target, stream, name):
        if name == "acp-stderr":
            raise RuntimeError("injected stderr start failure")
        return start_reader(target, stream, name)

    monkeypatch.setattr(native_transport, "WakePipe", make_pipe)
    monkeypatch.setattr(transport, "_start_reader", fail_reader)
    try:
        with pytest.raises(NativeError, match="injected"):
            transport.start()
        assert transport._reader_wake is transport._writer_wake is None and all(pipe._closed for pipe in pipes)
        with pytest.raises(NativeError, match="not writable") as error:
            transport.send(b"{}\n")
        assert error.value.write_status == "not_written"
    finally:
        transport.shutdown(1)
