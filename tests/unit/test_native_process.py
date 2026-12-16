"""Prove exit from the original process instance rather than the PID alone."""

from ctypes import set_errno, sizeof
from dataclasses import replace
from datetime import UTC, datetime
import errno
from hashlib import sha256
import os
import re
from stat import S_IFIFO, S_IFREG
import subprocess
import sys
from types import SimpleNamespace

import pytest

from chancery.native import process


def test_boot_history_requires_a_completed_interval_and_strict_boundaries():
    first = process.BootRecord("boot", 10, 200)
    shutdown = process.BootRecord("shutdown", 20, 200)
    second = process.BootRecord("boot", 30, 200)
    current = process.BootRecord("boot", 40, 300)
    history = process.BootHistory("a" * 64, 40, 200, (first, shutdown, second, current))

    assert history.interval_at(first.timestamp_us + 1) == (first, shutdown)
    assert history.interval_at(shutdown.timestamp_us - 1) == (first, shutdown)
    assert history.interval_at(current.timestamp_us - 1) == (second, current)
    assert history.interval_at(history.timestamp_us) == (second, current)
    for excluded in (
        first.timestamp_us - 1, first.timestamp_us, shutdown.timestamp_us, shutdown.timestamp_us + 1,
        second.timestamp_us, current.timestamp_us, current.timestamp_us + 1,
    ):
        assert history.interval_at(excluded) is None

    for invalid in (
        replace(history, sec=42, usec=301),
        replace(history, records=(first, second, shutdown, current)),
        replace(history, records=(first, shutdown, current, current)),
        replace(history, records=(first, shutdown, second)),
        replace(history, records=(first, shutdown, second, current, process.BootRecord("shutdown", 41, 0))),
    ):
        assert invalid.interval_at(first.timestamp_us + 1) is None


@pytest.mark.skipif(sys.platform != "darwin", reason="Needs Darwin's live boot accounting")
def test_darwin_boot_history_matches_live_sysctl_and_last():
    env = dict(os.environ, TZ="UTC", LC_ALL="C")

    def read_cli(*argv, timeout=2):
        try:
            return subprocess.check_output(argv, text=True, timeout=timeout, env=env, stderr=subprocess.STDOUT)
        except subprocess.CalledProcessError as exc:
            if "operation not permitted" in exc.output.lower() or "permission denied" in exc.output.lower():
                pytest.skip(f"Sandbox blocks independent boot evidence from {argv[0]}")
            raise

    def kernel_timeval():
        result = read_cli("/usr/sbin/sysctl", "-n", "kern.boottime")
        match = re.match(r"\{\s*sec\s*=\s*(\d+),\s*usec\s*=\s*(\d+)\s*\}", result)
        assert match is not None
        return tuple(map(int, match.groups()))

    # Darwin may adjust the boot timeval when setting the wall clock.
    for _ in range(3):
        before = kernel_timeval()
        history = process.read_boot_history()
        after = kernel_timeval()
        if before == after:
            break
    else:
        pytest.fail("Kernel boot timeval changed during each independent sample")

    assert history is not None
    assert (history.sec, history.usec) == before
    uuid = read_cli("/usr/sbin/sysctl", "-n", "kern.bootsessionuuid")
    assert history.boot_uuid_sha256 == sha256(uuid.strip().lower().encode("ascii")).hexdigest()

    def last_records(user):
        result = read_cli("/usr/bin/last", "-y", user, timeout=5)
        records = []
        for kind, stamp in re.findall(r"^(reboot|shutdown) time[ \t]+(.+)$", result, re.MULTILINE):
            utc = datetime.strptime(stamp.strip(), "%a %b %d %Y %H:%M").replace(tzinfo=UTC)
            records.append(("boot" if kind == "reboot" else kind, int(utc.timestamp()) // 60))
        return records

    # On Darwin, last reboot includes shutdowns even when last shutdown prints none.
    reboot_view = last_records("reboot")
    shutdown_view = last_records("shutdown")
    assert reboot_view
    for kind in ("boot", "shutdown"):
        cli = [minute for event, minute in reboot_view if event == kind]
        if kind == "shutdown":
            cli = [minute for event, minute in shutdown_view if event == kind] or cli
        assert cli == [record.sec // 60 for record in reversed(history.records) if record.kind == kind]


def test_process_exit_distinguishes_live_pid_and_reused_pid_in_same_scope(monkeypatch):
    monkeypatch.setattr(process, "_process_scope", lambda: "known-boot-scope")
    monkeypatch.setattr(process, "_process_birth", lambda pid: ("original-start", False))
    identity = process.process_identity(123)
    assert not process.process_has_exited(identity)
    monkeypatch.setattr(process, "_process_birth", lambda pid: ("new-process-start", False))
    assert process.process_has_exited(identity)
    assert not process.process_has_exited({"pid": 123})
    assert not process.process_has_exited(identity | {"scope": "other-host-or-boot"})


def test_hidden_process_is_never_treated_as_exited(monkeypatch):
    monkeypatch.setattr(process, "_process_scope", lambda: "known-boot-scope")

    def not_visible(pid):
        raise ProcessLookupError(pid)

    monkeypatch.setattr(process, "_process_birth", not_visible)
    identity = {"pid": 123, "scope": "known-boot-scope", "birth": "original-start"}
    monkeypatch.setattr(process.os, "kill", lambda pid, signal: None)
    assert not process.process_has_exited(identity)

    def not_permitted(pid, signal):
        raise PermissionError(pid)

    monkeypatch.setattr(process.os, "kill", not_permitted)
    assert not process.process_has_exited(identity)


def test_owned_process_exit_after_reboot_requires_saved_scope_birth_and_local_host(monkeypatch):
    monkeypatch.setattr(process, "_process_scope", lambda: "linux:current-boot:1:2")
    monkeypatch.setattr(process, "_host_identity", lambda: "this-host")
    monkeypatch.setattr(process, "process_group_identity", lambda pid: None)
    identity = {"pid": 123, "pgid": 123, "scope": "linux:original-boot:1:2",
                "birth": "original-start", "host": "this-host"}
    assert process.owned_process_state(identity) is process.ProcessExit.EXITED
    for different in ({"host": "other-host"}, {"birth": ""}, {"scope": "linux:current-boot:1:3"}):
        assert process.owned_process_state({**identity, **different}) is process.ProcessExit.UNKNOWN


def test_observation_group_must_be_the_session_launched_for_the_transport(monkeypatch):
    monkeypatch.setattr(process, "_process_scope", lambda: "known-boot-scope")
    monkeypatch.setattr(process, "_process_birth", lambda pid: ("original-start", False))
    monkeypatch.setattr(process.os, "getpgid", lambda pid: pid)
    monkeypatch.setattr(process.os, "getsid", lambda pid: pid)
    identity = process.process_group_identity(123)
    assert identity == {"pid": 123, "pgid": 123, "scope": "known-boot-scope", "birth": "original-start"}
    monkeypatch.setattr(process.os, "getsid", lambda pid: 456)
    assert process.process_group_identity(123) is None

    def no_session(pid):
        raise PermissionError(pid)

    monkeypatch.setattr(process.os, "getsid", no_session)
    assert process.process_group_identity(123) is None


@pytest.mark.parametrize("group_lookup", ["alive", "permission-denied", "absent"])
def test_observation_group_exit_requires_group_evidence_even_after_pid_is_reused(monkeypatch, group_lookup):
    monkeypatch.setattr(process, "_process_scope", lambda: "known-boot-scope")
    monkeypatch.setattr(process, "_process_birth", lambda pid: ("another-start", False))
    identity = {"pid": 123, "pgid": 123, "scope": "known-boot-scope", "birth": "original-start"}

    def check_group(pgid, signal):
        assert pgid == 123 and signal == 0
        if group_lookup == "absent":
            raise ProcessLookupError(pgid)
        if group_lookup == "permission-denied":
            raise PermissionError(pgid)

    monkeypatch.setattr(process.os, "killpg", check_group)
    assert process.process_group_has_exited(identity) is (group_lookup == "absent")
    assert not process.process_group_has_exited({"pid": 123, "scope": "known-boot-scope", "birth": "original-start"})
    assert not process.process_group_has_exited(identity | {"scope": "another-boot"})


@pytest.mark.parametrize("platform", ["darwin", "linux"])
@pytest.mark.parametrize("failure", [None, "launch-relation", "peer-descriptor", "peer-birth", "no-stdout-peer"])
def test_observer_tracks_only_verified_stdio_holders_including_detached_processes(monkeypatch, platform, failure):
    monkeypatch.setattr(process.sys, "platform", platform)
    monkeypatch.setattr(process, "_process_scope", lambda: "verified-system")
    host = process.os.getpid()
    launcher, writer, unrelated = host + 1, host + 2, host + 3

    # The writer is visible through inherited stdio even after reparenting.
    def candidates(pid):
        assert pid == launcher
        if failure == "launch-relation":
            raise PermissionError(pid)
        return {host, launcher, writer, unrelated}, {launcher, writer, unrelated}

    def pipe(pid, fd):
        pair = (15, 31) if fd in {19, 8} else (16, 37) if fd in {20, 9} else (24, 57)
        if platform == "darwin":
            names = tuple(str(number).encode("ascii") for number in pair)
            pair = names if pid == host else tuple(reversed(names))
        if pid == host:
            return pair
        if pid == writer and failure == "peer-descriptor":
            raise PermissionError(pid)
        if pid in {launcher, writer} and (failure != "no-stdout-peer" or fd == 20):
            return pair
        return None

    def birth(pid):
        if pid == writer and failure == "peer-birth":
            raise PermissionError(pid)
        return f"started-{pid}", False

    monkeypatch.setattr(process, f"_{platform}_stdio_candidates", candidates)
    fd_identity = "_darwin_socket_names" if platform == "darwin" else "_linux_pipe"
    fd_list = "_darwin_socket_fds" if platform == "darwin" else "_linux_pipe_fds"
    monkeypatch.setattr(process, fd_identity, pipe)
    monkeypatch.setattr(process, fd_list, lambda pid, **_: (19, 20))
    monkeypatch.setattr(process, "_process_birth", birth)
    monkeypatch.setattr(process.os, "getpgid", lambda pid: pid)
    monkeypatch.setattr(process.os, "getsid", lambda pid: pid)
    tracker = process.StdioProcessTracker.start(launcher, {0: 7, 1: 8, 2: 9})
    tracker.observe()
    state, remaining = tracker.observation_exit(rescan=False)
    assert state is process.ProcessExit.ALIVE
    expected = [launcher, writer] if failure in {None, "no-stdout-peer"} else [launcher]
    assert [member["pid"] for member in remaining] == expected
    assert tracker._stdout_witnessed is (failure != "launch-relation" and failure != "no-stdout-peer")


def test_unreadable_identity_retains_slot_without_adopting_a_recycled_session(monkeypatch):
    host = process.os.getpid()
    launcher, unrelated = host + 1, host + 2
    births = {launcher: "original-wrapper"}
    monkeypatch.setattr(process.sys, "platform", "darwin")
    monkeypatch.setattr(process, "_process_scope", lambda: "verified-system")
    monkeypatch.setattr(process, "_darwin_stdio_candidates", lambda _: (set(births), set(births)))
    monkeypatch.setattr(process, "_darwin_socket_fds", lambda pid, **_: (1,) if len(births) == 1 else ())
    monkeypatch.setattr(process, "_darwin_socket_names", lambda pid, fd: (
        (str(fd).encode(), str(fd + 3).encode()) if pid == host else (b"11", b"8")
    ))
    monkeypatch.setattr(process, "_process_birth", lambda pid: (births[pid], False))
    monkeypatch.setattr(process.os, "getpgid", lambda _: launcher)
    monkeypatch.setattr(process.os, "getsid", lambda _: launcher)
    tracker = process.StdioProcessTracker.start(launcher, {0: 7, 1: 8, 2: 9})
    original = process.process_identity(launcher)

    with monkeypatch.context() as unreadable:
        unreadable.setattr(process, "_process_birth", lambda _: (None, False))
        assert tracker.observation_exit(rescan=False) == (process.ProcessExit.ALIVE, [
            {**original, "exit_state": "unknown"},
        ])

    # The old session disappeared. An unrelated session reused its numeric ID.
    births.update({launcher: "unrelated-reused-leader", unrelated: "unrelated-member"})
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.UNKNOWN, [])


@pytest.mark.parametrize("platform", ["darwin", "linux"])
def test_session_witness_survives_an_unrelated_descriptor_timeout(monkeypatch, platform):
    host = process.os.getpid()
    unrelated, launcher, first, successor = range(host + 1, host + 5)
    scope = "original-boot"
    live = {unrelated, launcher, first}
    now = 0.0

    def birth(pid):
        if pid not in live:
            raise ProcessLookupError(pid)
        return f"birth-{pid}", False

    def slow_key(pid, fd):
        nonlocal now
        assert pid == unrelated and fd == 41
        now += process._OBSERVATION_SCAN_BUDGET + .02
        return None

    monkeypatch.setattr(process.sys, "platform", platform)
    monkeypatch.setattr(process, "monotonic", lambda: now)
    monkeypatch.setattr(process, "_process_scope", lambda: scope)
    monkeypatch.setattr(process, "_process_birth", birth)
    monkeypatch.setattr(process, "_pid_absent", lambda pid: pid not in live)
    monkeypatch.setattr(process.os, "getsid", lambda pid: pid if pid == unrelated else launcher)
    monkeypatch.setattr(process, f"_{platform}_stdio_candidates", lambda _: (live.copy(), live.copy()))
    descriptors = "_darwin_socket_fds" if platform == "darwin" else "_linux_pipe_fds"
    monkeypatch.setattr(process, descriptors, lambda pid, **_: (41,))
    monkeypatch.setattr(process, "_process_pipe_key", slow_key)

    original = process.process_identity(launcher)
    tracker = process.StdioProcessTracker({**original, "pgid": launcher}, ["key"], "key")
    tracker.observe()
    live.remove(launcher)
    live.add(successor)
    witnesses = [{**process.process_identity(pid), "exit_state": "alive"} for pid in (first, successor)]
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.ALIVE, witnesses)
    assert tracker.exit_diagnostic["after"]["reason"] == "process_scan_budget_exhausted"

    live.remove(first)
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.ALIVE, witnesses[1:])
    live.remove(successor)
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.UNKNOWN, [])


@pytest.mark.parametrize("replacement", [
    "file", "matching-pipe", "unreadable", "previous-member", "matched-then-replaced", "reused-pid",
])
def test_linux_rechecks_reused_fd_before_accepting_an_empty_census(monkeypatch, replacement):
    launcher, peer = process.os.getpid() + 1, process.os.getpid() + 2
    reads = 0

    def birth(pid):
        return ("reused" if pid == peer and reads > 1 and replacement == "reused-pid" else f"birth-{pid}"), False

    monkeypatch.setattr(process.sys, "platform", "linux")
    monkeypatch.setattr(process, "_process_scope", lambda: "original-boot")
    monkeypatch.setattr(process, "_process_birth", birth)
    monkeypatch.setattr(process.os, "getsid", lambda pid: pid)
    monkeypatch.setattr(process, "_linux_stdio_candidates", lambda _: ({peer}, {peer}))
    listed = []

    def list_fds(pid, **_):
        listed.append(pid)
        return (7,)

    monkeypatch.setattr(process, "_linux_pipe_fds", list_fds)
    stat = process.os.stat

    def fd_stat(path, *args, **kwargs):
        nonlocal reads
        if path != f"/proc/{peer}/fd/7":
            return stat(path, *args, **kwargs)
        reads += 1
        if reads == 1:
            if replacement == "unreadable":
                raise PermissionError(errno.EACCES, "FD inspection denied")
            if replacement != "matched-then-replaced":
                raise FileNotFoundError(errno.ENOENT, "FD changed after the listing")
            return SimpleNamespace(st_mode=S_IFIFO, st_dev=1, st_ino=2)
        return SimpleNamespace(st_mode=S_IFIFO if replacement == "matching-pipe" else S_IFREG, st_dev=1, st_ino=2)

    monkeypatch.setattr(process.os, "stat", fd_stat)
    original = process.process_identity(launcher) | {"pgid": launcher}
    member = process.process_identity(peer)
    key = process._pipe_key(1, 2)
    scan = process._scan_stdio(original, {key}, key, [member] if replacement == "previous-member" else [], [])
    assert scan.complete is (replacement == "file")
    assert scan.members == ([member] if replacement in {"matching-pipe", "matched-then-replaced"} else [])
    assert not scan.retryable
    assert set(listed) == {peer}
    assert (len(listed) > 1) is (replacement in {"file", "matching-pipe", "reused-pid"})


@pytest.mark.parametrize("change", ["matching-pipe", "settled-unrelated", "continued-churn"])
def test_linux_successful_stat_of_replacement_requires_a_stable_fd_census(monkeypatch, change):
    launcher, peer = process.os.getpid() + 1, process.os.getpid() + 2
    monkeypatch.setattr(process.sys, "platform", "linux")
    monkeypatch.setattr(process, "_process_scope", lambda: "original-boot")
    monkeypatch.setattr(process, "_process_birth", lambda pid: (f"birth-{pid}", False))
    monkeypatch.setattr(process.os, "getsid", lambda pid: pid)
    monkeypatch.setattr(process, "_linux_stdio_candidates", lambda _: ({peer}, {peer}))
    moved = False
    listings = 0

    def list_fds(pid, **_):
        nonlocal listings
        assert pid == peer
        if not moved:
            return (7,)
        listings += 1
        if change == "settled-unrelated":
            return (7, min(listings + 7, 9))
        if change == "continued-churn":
            return (7, listings + 7)
        return (7, 8)

    monkeypatch.setattr(process, "_linux_pipe_fds", list_fds)
    stat = process.os.stat

    def fd_stat(path, *args, **kwargs):
        nonlocal moved
        if path == f"/proc/{peer}/fd/7":
            moved = True
            return SimpleNamespace(st_mode=S_IFREG, st_dev=1, st_ino=3)
        if isinstance(path, str) and path.startswith(f"/proc/{peer}/fd/"):
            mode = S_IFIFO if change == "matching-pipe" else S_IFREG
            return SimpleNamespace(st_mode=mode, st_dev=1, st_ino=2)
        return stat(path, *args, **kwargs)

    monkeypatch.setattr(process.os, "stat", fd_stat)
    original = process.process_identity(launcher) | {"pgid": launcher}
    key = process._pipe_key(1, 2)
    scan = process._scan_stdio(original, {key}, key, [], [])
    assert scan.complete is (change == "settled-unrelated")
    assert scan.retryable is (change == "continued-churn")
    assert scan.members == ([process.process_identity(peer)] if change == "matching-pipe" else [])


@pytest.mark.parametrize("first_fill", ["full-once", "always-full", "permission-denied"])
def test_darwin_descriptor_list_retries_only_a_full_buffer_and_only_once(monkeypatch, first_fill):
    width = sizeof(process._DarwinFDInfo)
    fills = []

    def query(pid, flavor, argument, buffer, length):
        assert (pid, flavor, argument) == (123, 1, 0)
        if buffer is None:
            return width
        fills.append(length)
        if first_fill == "permission-denied":
            set_errno(errno.EACCES)
            return 0
        if first_fill == "always-full" or len(fills) == 1:
            return length
        buffer[0].fd, buffer[0].kind = 9, 2  # Socket.
        buffer[1].fd, buffer[1].kind = 10, 1  # Other descriptor types stay out of the result.
        return 2 * width

    monkeypatch.setattr(process, "_darwin_pidinfo", lambda: query)
    if first_fill == "full-once":
        assert process._darwin_socket_fds(123) == (9,)
    else:
        with pytest.raises(OSError):
            process._darwin_socket_fds(123)
    if first_fill == "permission-denied":
        assert len(fills) == 1
    else:
        assert len(fills) == 2 and fills[1] > fills[0]


@pytest.fixture
def observed_process(monkeypatch):
    member = {"pid": 123, "scope": "local", "birth": "original"}
    tracker = process.StdioProcessTracker({**member, "pgid": 123}, ["key"], "key")
    with monkeypatch.context() as live:
        live.setattr(process, "_scan_stdio", lambda *_: process._ProcessScan(
            [member], verified=[member], stdout_members=[member],
        ))
        tracker.observe()
    return tracker, member


def test_observation_requires_member_exit_on_both_sides_of_census(monkeypatch, observed_process):
    tracker, _ = observed_process
    exited = False
    monkeypatch.setattr(process, "process_has_exited", lambda _: exited)
    monkeypatch.setattr(process, "process_group_has_exited", lambda _: True)
    monkeypatch.setattr(process, "process_exit_state", lambda _: process.ProcessExit.EXITED)

    def scan(*args):
        nonlocal exited
        exited = True  # A member can hand off its descriptor during the first census.
        return process._ProcessScan([], complete=True)

    monkeypatch.setattr(process, "_scan_stdio", scan)
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.UNKNOWN, [])
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.EXITED, [])


def test_observation_verifies_natural_exit_after_two_unrelated_descriptor_changes(monkeypatch, observed_process):
    tracker, member = observed_process
    exited = False
    now = 0.0

    def advance_clock(delay):
        nonlocal now
        now += delay

    monkeypatch.setattr(process, "monotonic", lambda: now)
    monkeypatch.setattr(process, "sleep", advance_clock)
    monkeypatch.setattr(process, "process_has_exited", lambda _: exited)
    monkeypatch.setattr(process, "process_group_has_exited", lambda _: exited)
    monkeypatch.setattr(process, "process_exit_state",
                        lambda _: process.ProcessExit.EXITED if exited else process.ProcessExit.ALIVE)

    # After the witnessed process exits, only unrelated descriptors disturb
    # the first two retirement scans. The third census establishes absence.
    changed = process._ProcessScan([], retryable=True, issue={"reason": "descriptor_table_changed"})
    scans = iter([process._ProcessScan([member]), changed, changed, process._ProcessScan([], complete=True)])
    monkeypatch.setattr(process, "_scan_stdio", lambda *_: next(scans))

    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.ALIVE, [{**member, "exit_state": "alive"}])
    exited = True
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.EXITED, [])
    assert next(scans, None) is None


def test_observation_retirement_cannot_supply_live_stdout_witness(monkeypatch):
    member = {"pid": 123, "scope": "local", "birth": "original"}
    tracker = process.StdioProcessTracker({**member, "pgid": 123}, ["key"], "key")
    scans = iter([process._ProcessScan([member], verified=[member], stdout_members=[member]),
                  process._ProcessScan([], complete=True)])
    monkeypatch.setattr(process, "_scan_stdio", lambda *_: next(scans))
    monkeypatch.setattr(process, "process_has_exited", lambda _: True)
    monkeypatch.setattr(process, "process_group_has_exited", lambda _: True)
    monkeypatch.setattr(process, "process_exit_state", lambda _: process.ProcessExit.EXITED)

    tracker.observe_retiring()
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.UNKNOWN, [])
    assert tracker.exit_diagnostic["before"]["reason"] == "observer_stdout_unverified"


def test_observation_does_not_treat_live_reused_pending_pid_as_exited(monkeypatch, observed_process):
    tracker, _ = observed_process
    candidate = {"pid": 124, "scope": "local", "birth": "seen-before-enumeration", "fd": 41}
    scan = process._ProcessScan([], pending=[candidate])
    monkeypatch.setattr(process, "_scan_stdio", lambda *_: scan)
    tracker.observe_retiring()
    monkeypatch.setattr(process, "_scan_stdio", lambda *_: process._ProcessScan([], complete=True))
    monkeypatch.setattr(process, "_process_scope", lambda: "local")
    monkeypatch.setattr(process, "process_has_exited", lambda _: True)
    monkeypatch.setattr(process, "process_group_has_exited", lambda _: True)
    monkeypatch.setattr(process, "process_exit_state", lambda _: process.ProcessExit.EXITED)
    monkeypatch.setattr(process, "_process_birth", lambda _: ("replacement", False))
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.UNKNOWN, [])
    assert tracker.exit_diagnostic["before"]["pid"] == candidate["pid"]
    monkeypatch.setattr(process, "_process_birth", lambda _: ("replacement", True))
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.EXITED, [])


@pytest.fixture
def enumerate_unrelated_process(monkeypatch, observed_process):
    def install(platform):
        tracker, writer = observed_process
        peer = writer["pid"] + 1
        monkeypatch.setattr(process.sys, "platform", platform)
        monkeypatch.setattr(process, "_process_scope", lambda: writer["scope"])
        monkeypatch.setattr(process, f"_{platform}_stdio_candidates", lambda _: ({peer}, {peer}))
        monkeypatch.setattr(process, "_process_birth", lambda pid: (f"born-{pid}", False))
        monkeypatch.setattr(process.os, "getsid", lambda pid: pid)
        monkeypatch.setattr(process, "process_has_exited", lambda _: True)
        monkeypatch.setattr(process, "process_group_has_exited", lambda _: True)
        monkeypatch.setattr(process, "process_exit_state", lambda _: process.ProcessExit.EXITED)
        return tracker, peer

    return install


@pytest.mark.parametrize("slow_call", ["first-fill", "second-count"])
def test_darwin_fd_enum_stops_when_a_full_buffer_or_resizing_overruns_budget(
    monkeypatch, enumerate_unrelated_process, slow_call,
):
    tracker, peer = enumerate_unrelated_process("darwin")
    width = sizeof(process._DarwinFDInfo)
    now = 0.0
    queries = []
    monkeypatch.setattr(process, "monotonic", lambda: now)

    def query(pid, flavor, argument, buffer, length):
        nonlocal now
        assert (pid, flavor, argument) == (peer, 1, 0)
        queries.append(("count" if buffer is None else "fill", now))
        if slow_call == "first-fill" and len(queries) == 2 or slow_call == "second-count" and len(queries) == 3:
            now = .150
        return width if buffer is None else length

    monkeypatch.setattr(process, "_darwin_pidinfo", lambda: query)
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.UNKNOWN, [])
    expected = [("count", 0), ("fill", 0)]
    if slow_call == "second-count":
        expected.append(("count", 0))
    assert queries == expected
    diagnostic = tracker.exit_diagnostic
    assert diagnostic["after"]["reason"] == "process_scan_budget_exhausted"
    assert not diagnostic["scans"][0]["complete"]


def test_linux_fd_enum_checks_budget_before_getting_another_directory_entry(
    monkeypatch, enumerate_unrelated_process,
):
    tracker, peer = enumerate_unrelated_process("linux")
    now = 0.0
    visited = []
    closed = False
    monkeypatch.setattr(process, "monotonic", lambda: now)

    class Fds:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            nonlocal closed
            closed = True

        def __iter__(self):
            return self

        def __next__(self):
            nonlocal now
            if len(visited) == 128:
                raise StopIteration
            visited.append(len(visited) + 1)
            if len(visited) == 2:
                now = .150
            return SimpleNamespace(name=str(visited[-1]))

    def descriptors(path):
        assert path == f"/proc/{peer}/fd"
        return Fds()

    monkeypatch.setattr(process.os, "scandir", descriptors)
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.UNKNOWN, [])
    assert visited == [1, 2] and closed
    diagnostic = tracker.exit_diagnostic
    assert diagnostic["after"]["reason"] == "process_scan_budget_exhausted"
    assert not diagnostic["scans"][0]["complete"]


def test_descriptor_budget_stops_between_keys_and_retains_the_seen_endpoint(monkeypatch, observed_process):
    tracker, writer = observed_process
    peer = writer["pid"] + 1
    now = 0.0
    reads = []
    monkeypatch.setattr(process, "monotonic", lambda: now)
    monkeypatch.setattr(process.sys, "platform", "linux")
    monkeypatch.setattr(process, "_process_scope", lambda: writer["scope"])
    monkeypatch.setattr(process, "_linux_stdio_candidates", lambda _: ({peer}, {peer}))
    monkeypatch.setattr(process, "_linux_pipe_fds", lambda pid, **_: (41, 42, 43))
    monkeypatch.setattr(process, "_process_birth", lambda pid: (f"born-{pid}", False))
    monkeypatch.setattr(process.os, "getsid", lambda pid: pid)
    monkeypatch.setattr(process, "process_has_exited", lambda _: True)
    monkeypatch.setattr(process, "process_group_has_exited", lambda _: True)

    monkeypatch.setattr(process, "process_exit_state", lambda _: process.ProcessExit.EXITED)

    def read_key(pid, fd):
        nonlocal now
        assert pid == peer
        reads.append(fd)
        now += .121
        return "key" if fd == 41 else None

    monkeypatch.setattr(process, "_process_pipe_key", read_key)
    assert tracker.observation_exit(rescan=True) == (process.ProcessExit.UNKNOWN, [])
    assert reads == [41]
    assert tracker._pending == [
        {"pid": peer, "scope": writer["scope"], "birth": f"born-{peer}", "fd": 41},
    ]
    assert tracker.exit_diagnostic["scans"][0]["reason"] == "process_scan_budget_exhausted"
