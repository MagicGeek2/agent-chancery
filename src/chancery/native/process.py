"""Track native process identities and retire Codex observation slots."""

from contextlib import ExitStack
from ctypes import (
    CDLL, Structure, byref, c_char, c_int, c_ubyte, c_uint32, c_uint64, c_void_p, get_errno, set_errno,
    sizeof,
)
from dataclasses import dataclass, field
from enum import Enum, auto
import errno
from functools import cache
from hashlib import sha256
import os
from pathlib import Path
from secrets import token_hex
import socket
from socket import AF_UNIX
from stat import S_ISFIFO
import subprocess
import sys
from tempfile import TemporaryDirectory, gettempdir
from time import monotonic, sleep


class _DarwinBSDInfo(Structure):
    # struct proc_bsdinfo from sys/proc_info.h, with unused fields grouped by width.
    _fields_ = [
        ("flags", c_uint32), ("status", c_uint32), ("xstatus", c_uint32), ("pid", c_uint32),
        ("parent_and_credentials", c_uint32 * 8), ("names", c_char * 48), ("files_group_and_tty", c_uint32 * 6),
        ("start_seconds", c_uint64), ("start_microseconds", c_uint64),
    ]


class _DarwinSocketInfo(Structure):
    # struct socket_fdinfo in sys/proc_info.h, including the two sockaddr_un
    # unions from its SOCKINFO_UN variant.
    _fields_ = [
        ("file_and_socket_info", c_char * 256), ("kind", c_int), ("reserved", c_uint32),
        ("handles", c_uint64 * 2), ("local_address", c_ubyte * 255), ("peer_address", c_ubyte * 255),
    ]


class _DarwinFDInfo(Structure):
    _fields_ = [("fd", c_int), ("kind", c_uint32)]


class ProcessExit(Enum):
    EXITED = auto()
    ALIVE = auto()
    UNKNOWN = auto()


@cache
def _darwin_libproc():
    return CDLL("/usr/lib/libproc.dylib", use_errno=True)


@cache
def _darwin_pidinfo():
    pidinfo = _darwin_libproc().proc_pidinfo
    pidinfo.argtypes = [c_int, c_int, c_uint64, c_void_p, c_int]
    pidinfo.restype = c_int
    return pidinfo


@cache
def _process_scope():
    try:
        if sys.platform == "darwin":
            boot = subprocess.run(["/usr/sbin/sysctl", "-n", "kern.bootsessionuuid"], check=True,
                                  capture_output=True, text=True, timeout=1).stdout.strip()
            return f"darwin:{boot}" if boot else None
        if sys.platform == "linux":
            if os.readlink("/proc/self") != str(os.getpid()):
                return None
            boot = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
            namespace = os.stat("/proc/self/ns/pid")
            return f"linux:{boot}:{namespace.st_dev}:{namespace.st_ino}" if boot else None
    except (OSError, subprocess.SubprocessError, ValueError):
        pass
    return None


def _process_birth(pid):
    if sys.platform == "darwin":
        info = _DarwinBSDInfo()
        set_errno(0)
        count = _darwin_pidinfo()(pid, 3, 0, byref(info), sizeof(info))  # PROC_PIDTBSDINFO
        if count == 0 and get_errno() == errno.ESRCH:
            raise ProcessLookupError(pid)
        if count != sizeof(info) or info.pid != pid or not info.start_seconds:
            return None, False
        return _darwin_birth(info), info.status == 5  # SZOMB
    if sys.platform == "linux":
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="ascii", errors="replace")
        except FileNotFoundError as exc:
            raise ProcessLookupError(pid) from exc
        return _linux_stat_birth(pid, stat)
    return None, False


def _linux_stat_birth(pid, stat):
    # The process name can itself contain spaces and parentheses.
    fields = stat.rsplit(")", 1)[1].split()
    start_tick = int(fields[19])  # Field 22.
    if stat.partition(" ")[0] != str(pid) or start_tick <= 0:
        return None, False
    return str(start_tick), fields[0] in {"Z", "X"}


def _darwin_birth(info):
    return f"{info.start_seconds}:{info.start_microseconds}"


def process_identity(pid):
    if type(pid) is not int or pid <= 0 or not (scope := _process_scope()):
        return None
    try:
        birth, exited = _process_birth(pid)
    except (OSError, ValueError, IndexError):
        return None
    return {"pid": pid, "scope": scope, "birth": birth} if birth and not exited else None


def _scoped_pid(identity):
    if not isinstance(identity, dict) or not (scope := _process_scope()) or identity.get("scope") != scope:
        return None
    pid, birth = identity.get("pid"), identity.get("birth")
    return pid if type(pid) is int and pid > 0 and isinstance(birth, str) and birth else None


def process_exit_state(identity):
    if (pid := _scoped_pid(identity)) is None:
        return ProcessExit.UNKNOWN
    try:
        birth, exited = _process_birth(pid)
    except ProcessLookupError:
        return ProcessExit.EXITED if _pid_absent(pid) else ProcessExit.UNKNOWN
    except (OSError, ValueError, IndexError):
        return ProcessExit.UNKNOWN
    if birth is None:
        return ProcessExit.UNKNOWN
    return ProcessExit.EXITED if exited or birth != identity["birth"] else ProcessExit.ALIVE


def process_has_exited(identity):
    return process_exit_state(identity) is ProcessExit.EXITED


def _pending_process_has_exited(candidate):
    pid = _scoped_pid(candidate)
    if pid is None:
        return False
    try:
        birth, exited = _process_birth(pid)
    except ProcessLookupError:
        return _pid_absent(pid)
    except (OSError, ValueError, IndexError, AttributeError):
        return False
    # Either instance could have held the endpoint if the PID was recycled
    # during enumeration. A different live birth alone does not settle it.
    return bool(birth) and exited


def _pid_absent(pid):
    # A hidden process may look absent in the process table. Check the kernel
    # without sending a signal before treating the instance as gone.
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except OSError:
        pass
    return False


def process_group_identity(pid):
    """Witness the dedicated session and group created for the transport child."""
    if (identity := process_identity(pid)) is None:
        return None
    try:
        if os.getpgid(pid) != pid or os.getsid(pid) != pid or process_identity(pid) != identity:
            return None
    except OSError:
        return None
    return {**identity, "pgid": pid}


def process_group_has_exited(identity):
    if not isinstance(identity, dict) or type(pgid := identity.get("pgid")) is not int or pgid <= 0:
        return False
    if pgid != identity.get("pid") or not process_has_exited(identity):
        return False
    return process_group_absent(pgid)


def process_group_absent(pgid):
    # A wrapper can die while members of its group retain the native write end.
    # Signal 0 checks for any member without signaling or changing its state.
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return True
    except OSError:
        pass
    return False


@cache
def _darwin_descriptor_queries():
    libproc = _darwin_libproc()
    pids = libproc.proc_listpids
    pids.argtypes = [c_uint32, c_uint32, c_void_p, c_int]
    pids.restype = c_int
    fdinfo = libproc.proc_pidfdinfo
    fdinfo.argtypes = [c_int, c_int, c_int, c_void_p, c_int]
    fdinfo.restype = c_int
    return pids, fdinfo


def _darwin_pids(selector, value):
    pids, _ = _darwin_descriptor_queries()
    size = pids(selector, value, None, 0)
    if size <= 0:
        raise OSError("Could not enumerate processes")
    buffer = (c_int * (size // sizeof(c_int) + 128))()
    set_errno(0)
    used = pids(selector, value, buffer, sizeof(buffer))
    if used < 0 or (used == 0 and get_errno()) or used >= sizeof(buffer) or used % sizeof(c_int):
        raise OSError("Incomplete process list")
    return {pid for pid in buffer[:used // sizeof(c_int)] if pid > 0}


def _descendants(launcher, children):
    seen, pending = {launcher}, [launcher]
    while pending:
        fresh = children(pending.pop()) - seen
        seen.update(fresh)
        pending.extend(fresh)
    return seen - {launcher}


def _darwin_stdio_candidates(launcher):
    # Enumerate all sessions. Inspect descriptors of the service user, the
    # launch tree, and members of the managed session.
    peers = _darwin_pids(4, os.geteuid()) | _descendants(launcher, lambda pid: _darwin_pids(6, pid))
    return _darwin_pids(1, 0) | peers, peers


def _deadline_reached(deadline):
    return deadline is not None and monotonic() >= deadline


def _check_descriptor_budget(deadline):
    if _deadline_reached(deadline):
        raise TimeoutError(errno.ETIMEDOUT, "Process descriptor enumeration exceeded its deadline")


def _darwin_socket_fds(pid, *, deadline=None):
    query = _darwin_pidinfo()
    width = sizeof(_DarwinFDInfo)
    capacity = 0
    for _ in range(2):
        _check_descriptor_budget(deadline)
        set_errno(0)
        size = query(pid, 1, 0, None, 0)  # PROC_PIDLISTFDS
        _check_descriptor_budget(deadline)
        if size == 0 and get_errno() in {0, errno.ESRCH}:
            return ()
        if size <= 0:
            raise OSError(get_errno() or errno.EIO, "Could not enumerate process descriptors")
        records = (_DarwinFDInfo * max(capacity, size // width + 16))()
        _check_descriptor_budget(deadline)
        set_errno(0)
        used = query(pid, 1, 0, records, sizeof(records))
        _check_descriptor_budget(deadline)
        error = get_errno()
        if used == 0 and error in {0, errno.ESRCH}:
            return ()
        if used <= 0 or used % width or error:
            raise OSError(error or errno.EIO, "Incomplete process descriptors")
        if used < sizeof(records):
            sockets = []
            for index in range(used // width):
                _check_descriptor_budget(deadline)
                info = records[index]
                if info.kind == 2:  # PROX_FDTYPE_SOCKET
                    sockets.append(info.fd)
            _check_descriptor_budget(deadline)
            return tuple(sockets)
        capacity = max(2 * len(records), used // width + 16)
    raise OSError(errno.ENOSPC, "Process descriptor list remained full")


def _darwin_socket_names(pid, fd):
    _, fdinfo = _darwin_descriptor_queries()
    info = _DarwinSocketInfo()
    set_errno(0)
    size = fdinfo(pid, fd, 3, byref(info), sizeof(info))  # PROC_PIDFDSOCKETINFO
    if size == sizeof(info):
        if info.kind == 3:  # SOCKINFO_UN
            return tuple(_darwin_socket_name(addr) for addr in (info.local_address, info.peer_address))
        return None
    raise OSError(get_errno() or errno.EIO, "Could not inspect a process's socket descriptor")


def _darwin_socket_name(addr):
    return bytes(addr[2:addr[0]]).split(b"\0", 1)[0] if addr[1] == AF_UNIX else b""


def _linux_stdio_candidates(launcher):
    uid = str(os.geteuid()).encode("ascii")
    all_pids, peers = set(), set()
    children = {}
    for path in Path("/proc").iterdir():
        if not path.name.isdecimal():
            continue
        try:
            status = (path / "status").read_bytes().splitlines()
        except (FileNotFoundError, ProcessLookupError):
            continue
        fields = dict(line.split(b":", 1) for line in status if line.startswith((b"Uid:", b"PPid:")))
        if not fields.keys() >= {b"Uid", b"PPid"}:
            raise OSError("Could not verify process ownership or ancestry")
        pid = int(path.name)
        all_pids.add(pid)
        if uid in fields[b"Uid"].split()[1:2]:  # Effective uid.
            peers.add(pid)
        children.setdefault(int(fields[b"PPid"]), set()).add(pid)
    return all_pids, peers | _descendants(launcher, lambda pid: children.get(pid, set()))


def _linux_pipe_fds(pid, *, deadline=None):
    _check_descriptor_budget(deadline)
    try:
        with os.scandir(f"/proc/{pid}/fd") as entries:
            fds = []
            while True:
                _check_descriptor_budget(deadline)
                entry = next(entries, None)
                if entry is None:
                    _check_descriptor_budget(deadline)
                    return tuple(fds)
                if entry.name.isdecimal():
                    fds.append(int(entry.name))
    except (FileNotFoundError, ProcessLookupError):
        _check_descriptor_budget(deadline)
        return ()


def _linux_pipe(pid, fd):
    info = os.stat(f"/proc/{pid}/fd/{fd}")
    return (info.st_dev, info.st_ino) if S_ISFIFO(info.st_mode) else None


def _pipe_key(*identity):
    return sha256(":".join(map(str, identity)).encode("ascii")).hexdigest()


def _stdio_keys(descriptors):
    try:
        if sys.platform == "darwin":
            pipe = _darwin_socket_names
        elif sys.platform == "linux":
            pipe = _linux_pipe
        else:
            return [], None
        records = {peer_fd: pipe(os.getpid(), fd) for peer_fd, fd in descriptors.items()}
        if records.keys() != {0, 1, 2} or any(key is None or not all(key) for key in records.values()):
            return [], None
        if sys.platform == "darwin":
            return sorted({sha256(name).hexdigest() for pair in records.values() for name in pair}), (
                sha256(records[1][1]).hexdigest()
            )
        return sorted({_pipe_key(*pair) for pair in records.values()}), _pipe_key(*records[1])
    except (OSError, ValueError, IndexError, AttributeError):
        return [], None


def _process_pipe_key(pid, fd):
    if sys.platform == "darwin":
        names = _darwin_socket_names(pid, fd)
        return sha256(names[0]).hexdigest() if names and names[0] else None
    key = _linux_pipe(pid, fd)
    return _pipe_key(*key) if key else None


def _exit_issue(reason, *, error=None, **fields):
    issue = {"reason": reason, **{key: value for key, value in fields.items() if value is not None}}
    if error is not None:
        issue["error"] = type(error).__name__
        if getattr(error, "errno", None) is not None:
            issue["errno"] = error.errno
    return issue


@dataclass
class _ProcessScan:
    members: list
    complete: bool = False
    verified: list = field(default_factory=list)
    stdout_members: list = field(default_factory=list)
    retryable: bool = False
    pending: list = field(default_factory=list)
    issue: dict | None = None
    budget_issue: dict | None = None

    @property
    def stdout(self):
        return bool(self.stdout_members)

    def note(self, reason, **fields):
        if self.issue is None:
            self.issue = _exit_issue(reason, **fields)

    def remember_pending(self, member, fd):
        if fd is not None:
            self.pending.append({**member, "fd": fd})

    def expire(self, **fields):
        self.complete = self.retryable = False
        self.budget_issue = self.budget_issue or _exit_issue("process_scan_budget_exhausted", **fields)
        self.issue = self.issue or self.budget_issue

    def exit_check(self):
        issue = self.issue
        if issue is None and self.members:
            issue = _exit_issue("stdio_process_present", pid=self.members[0]["pid"])
        if issue is None and not self.complete:
            issue = _exit_issue("process_census_incomplete")
        return {"complete": self.complete, "retryable": self.retryable, **(issue or {})}


@dataclass
class _DescriptorScan:
    matches: dict = field(default_factory=dict)
    changed: bool = False
    unreadable: bool = False
    issue: dict | None = None
    unscanned_fd: int | None = None


_FD_CHANGED = {errno.EBADF, errno.ENOENT, errno.ENOTSOCK, errno.ESRCH}
# Stagger checks across the short descriptor bursts measured by F6.
_OBSERVATION_RECHECK_DELAYS = (.007, .017, .029)
_OBSERVATION_SCAN_BUDGET = .120


def _wait_to_recheck(deadline, delay):
    if monotonic() + delay >= deadline:
        return False
    sleep(delay)
    return monotonic() < deadline


def _scan_descriptors(pid, listed, keys, deadline):
    scan = _DescriptorScan()
    for fd in listed:
        if _deadline_reached(deadline):
            scan.unscanned_fd = fd
            break
        try:
            key = _process_pipe_key(pid, fd)
        except OSError as exc:
            turnover = exc.errno in _FD_CHANGED
            scan.changed |= turnover
            scan.unreadable |= not turnover
            reason = "descriptor_key_turnover" if turnover else "descriptor_key_unreadable"
            scan.issue = scan.issue or _exit_issue(reason, pid=pid, fd=fd, error=exc)
        except (ValueError, IndexError, AttributeError) as exc:
            scan.unreadable = True
            scan.issue = scan.issue or _exit_issue("descriptor_key_unreadable", pid=pid, fd=fd, error=exc)
        else:
            if key in keys:
                scan.matches[fd] = key
    return scan


def _inspect_descriptors(pid, descriptors, keys, *, related, deadline):
    if _deadline_reached(deadline):
        return _DescriptorScan()
    listed = set(descriptors(pid, deadline=deadline))
    scan = _scan_descriptors(pid, sorted(listed), keys, deadline)
    if scan.matches or related and scan.changed:
        scan.unreadable |= scan.changed
        return scan
    if scan.unreadable:
        return scan
    # Even a successful key lookup may have read a replacement in a stale
    # FD number. Re-enumerate and check the keys before relying on absence.
    for _ in range(2):
        if _deadline_reached(deadline):
            break
        relisted = set(descriptors(pid, deadline=deadline))
        scan = _scan_descriptors(pid, sorted(relisted), keys, deadline)
        if _deadline_reached(deadline):
            break
        if not (scan.matches or scan.unreadable or scan.changed):
            checked = set(descriptors(pid, deadline=deadline))
            if checked != relisted:
                scan.changed = True
                scan.issue = _exit_issue("descriptor_table_changed", pid=pid,
                                         fd_count=len(relisted), checked_fd_count=len(checked))
        if scan.matches or related and (scan.changed or relisted != listed):
            scan.unreadable = True
            if not scan.matches and scan.issue is None:
                scan.issue = _exit_issue("associated_descriptor_table_changed", pid=pid,
                                         fd_count=len(listed), checked_fd_count=len(relisted))
        if scan.unreadable or not scan.changed:
            break
    return scan


def _verified_session_member(identity, sid):
    try:
        return (process_exit_state(identity) is ProcessExit.ALIVE and os.getsid(identity["pid"]) == sid
                and process_exit_state(identity) is ProcessExit.ALIVE)
    except OSError:
        return False


def _scan_stdio(launcher, keys, stdout_key, seen, verified, pending=(), deadline=None):
    result = _ProcessScan([])
    if _deadline_reached(deadline):
        result.expire()
        return result
    if (not isinstance(launcher, dict) or not (scope := _process_scope()) or launcher.get("scope") != scope
            or type(sid := launcher.get("pid")) is not int or sid <= 0 or launcher.get("pgid") != sid
            or not isinstance(launcher.get("birth"), str) or not launcher["birth"]
            or not isinstance(stdout_key, str) or stdout_key not in keys):
        result.note("launcher_or_stdio_identity_unverified")
        return result
    try:
        if sys.platform == "darwin":
            all_pids, peers = _darwin_stdio_candidates(sid)
            descriptors = _darwin_socket_fds
        elif sys.platform == "linux":
            all_pids, peers = _linux_stdio_candidates(sid)
            descriptors = _linux_pipe_fds
        else:
            result.note("process_census_unsupported")
            return result
    except (OSError, ValueError, IndexError, AttributeError) as exc:
        result.note("process_list_unreadable", error=exc)
        return result
    observed = {member["pid"] for member in seen if not process_has_exited(member)}
    observed.update(candidate["pid"] for candidate in pending if not _pending_process_has_exited(candidate))
    peers.update(observed)
    anchor = next((member for member in (launcher, *verified)
                   if (member["pid"] != sid or member["birth"] == launcher["birth"])
                   and _verified_session_member(member, sid)), None)
    session_members = []
    unreadable = changed = False
    for pid in sorted((all_pids | peers) - {os.getpid()}):
        if _deadline_reached(deadline):
            result.expire(pid=pid)
            break
        try:
            in_session = os.getsid(pid) == sid  # start_new_session makes the original PGID and SID equal.
        except ProcessLookupError as exc:
            # Darwin can list lingering PIDs for which there is no live
            # session. A previously witnessed member still needs verification.
            if pid in observed:
                unreadable = True
                result.note("session_identity_unreadable", pid=pid, error=exc)
            continue
        except OSError as exc:
            unreadable = True
            result.note("session_identity_unreadable", pid=pid, error=exc)
            continue
        if not in_session and pid not in peers:
            continue
        try:
            birth, exited = _process_birth(pid)
        except ProcessLookupError as exc:
            if pid in observed or not _pid_absent(pid):
                unreadable = True
                result.note("candidate_birth_unreadable", pid=pid, phase="before", error=exc)
            continue
        except (OSError, ValueError, IndexError, AttributeError) as exc:
            unreadable = True
            result.note("candidate_birth_unreadable", pid=pid, phase="before", error=exc)
            continue
        if exited:
            continue
        if not birth:
            unreadable = True
            result.note("candidate_birth_unreadable", pid=pid, phase="before")
            continue
        related = in_session or pid in observed
        try:
            census = _inspect_descriptors(pid, descriptors, keys, related=related, deadline=deadline)
        except (OSError, ValueError, IndexError, AttributeError) as exc:
            census = _DescriptorScan(unreadable=True, issue=_exit_issue("descriptor_list_unreadable", pid=pid, error=exc))
        matches = census.matches
        unreadable |= census.unreadable
        changed |= census.changed
        result.issue = result.issue or census.issue
        member = {"pid": pid, "scope": scope, "birth": birth}
        matched_fd = min(matches, default=None)
        if _deadline_reached(deadline):
            result.remember_pending(member, matched_fd)
            result.expire(pid=pid, fd=census.unscanned_fd)
            break
        check = "session_identity_unreadable"
        try:
            in_verified_session = anchor is not None and in_session and os.getsid(pid) == sid
            stable_fds = True
            if matches:
                checked = _scan_descriptors(pid, matches, keys, deadline)
                stable_fds = matches == checked.matches
                if checked.issue is not None and result.issue is None:
                    result.issue = {**checked.issue, "reason": "matched_descriptor_changed"}
            if _deadline_reached(deadline):
                result.remember_pending(member, matched_fd)
                result.expire(pid=pid, fd=matched_fd)
                break
            check = "candidate_birth_unreadable"
            checked_birth, exited = _process_birth(pid)
        except ProcessLookupError as exc:
            # A witnessed endpoint can outlive its holder in a process not
            # yet listed by this census. Preserve the doubt for this decision.
            absent = _pid_absent(pid)
            if matches or related or not absent:
                unreadable = True
                reason = "matched_holder_disappeared" if matches and absent else check
                result.note(reason, pid=pid, fd=matched_fd, phase="after", error=exc,
                            matched=bool(matches), related=related, pid_absent=absent)
                if not absent:
                    result.remember_pending(member, matched_fd)
            else:
                changed = True
                result.note("candidate_exited_during_scan", pid=pid, error=exc,
                            matched=False, related=False, pid_absent=True)
            continue
        except (OSError, ValueError, IndexError, AttributeError) as exc:
            unreadable = True
            result.note(check, pid=pid, fd=matched_fd, phase="after", error=exc)
            result.remember_pending(member, matched_fd)
            continue
        if checked_birth != birth:
            unreadable = True
            reason = "candidate_birth_changed" if checked_birth else "candidate_birth_unreadable"
            result.note(reason, pid=pid, fd=matched_fd, phase="after")
            result.remember_pending(member, matched_fd)
            continue
        if exited:
            if matches:
                result.members.append(member)
            if matches or related:
                unreadable = True
                result.note("associated_process_exited_during_scan", pid=pid, fd=matched_fd)
            else:
                changed = True
                result.note("candidate_exited_during_scan", pid=pid)
            continue
        if not in_session and not matches:
            continue
        result.members.append(member)
        unreadable |= not stable_fds
        if not stable_fds:
            result.note("matched_descriptor_changed", pid=pid, fd=matched_fd)
        elif matches and census.unreadable:
            result.note("matching_stdio_endpoint", pid=pid, fd=matched_fd)
        if stable_fds and matches:
            result.verified.append(member)
            if stdout_key in matches.values():
                result.stdout_members.append(member)
        elif in_verified_session:
            session_members.append(member)
    # A birth-verified member can keep anchoring the original session after
    # the launcher exits, even without a stable stdio descriptor.
    if session_members and not _deadline_reached(deadline) and _verified_session_member(anchor, sid):
        result.verified.extend(session_members)
    if _deadline_reached(deadline):
        result.expire()
    else:
        result.complete = not (changed or unreadable)
        result.retryable = changed and not unreadable
    return result


class StdioProcessTracker:
    """Track the launcher and witnessed stdio holders for one observation slot."""

    def __init__(self, launcher, keys, stdout_key):
        self._launcher = launcher
        self._keys = set(keys)
        self._stdout_key = stdout_key
        self._members = []
        self._pending = []
        self._verified = [{key: launcher[key] for key in ("pid", "scope", "birth")}] if launcher else []
        self._stdout_witnessed = False
        self.exit_diagnostic = None

    @classmethod
    def start(cls, pid, descriptors):
        keys, stdout = _stdio_keys(descriptors)
        return cls(process_group_identity(pid), keys, stdout)

    def observe(self):
        # Called on an initialized observation connection. Record a positive
        # stdout witness even when other process or descriptor reads were incomplete.
        scan = self._scan(monotonic() + _OBSERVATION_SCAN_BUDGET)
        self._stdout_witnessed |= scan.stdout

    def observe_retiring(self):
        # Retirement can discover more processes but cannot supply a live witness.
        self._scan(monotonic() + _OBSERVATION_SCAN_BUDGET)

    def _scan(self, deadline):
        scan = _scan_stdio(self._launcher, self._keys, self._stdout_key,
                           self._members, self._verified, self._pending, deadline)
        self._members.extend(member for member in scan.members if member not in self._members)
        pending_pids = {member["pid"] for member in self._pending}
        self._pending.extend(member for member in scan.pending if member["pid"] not in pending_pids)
        self._verified.extend(member for member in scan.verified if member not in self._verified)
        return scan

    def _exit_blocker(self):
        if not self._stdout_witnessed:
            return _exit_issue("observer_stdout_unverified")
        for member in self._members:
            if not process_has_exited(member):
                return _exit_issue("stdio_process_exit_unverified", pid=member["pid"])
        for candidate in self._pending:
            if not _pending_process_has_exited(candidate):
                return _exit_issue("pending_stdio_process_exit_unverified", pid=candidate["pid"], fd=candidate["fd"])
        if not process_group_has_exited(self._launcher):
            return _exit_issue("launcher_group_exit_unverified")
        return None

    def _check_exit(self, *, rescan):
        before = self._exit_blocker()
        if before is not None and not rescan:
            self.exit_diagnostic = {"before": before, "scans": []}
            return False
        deadline = monotonic() + _OBSERVATION_SCAN_BUDGET
        scan = self._scan(deadline)
        scans = [scan]
        # Give an otherwise empty retirement census a fresh chance when an
        # unrelated descriptor changed. A live witness continues to hold the slot.
        for delay in _OBSERVATION_RECHECK_DELAYS:
            if before is not None or not scan.retryable or scan.members or scan.pending:
                break
            if not _wait_to_recheck(deadline, delay):
                break
            scan = self._scan(deadline)
            scans.append(scan)
        after = scan.budget_issue
        if before is None and scan.complete and not scan.members:
            # A departing process could have handed off the endpoint; require
            # all known members to be gone on both sides of the final census.
            after = self._exit_blocker()
            if _deadline_reached(deadline):
                after = _exit_issue("process_scan_budget_exhausted")
            if after is None:
                return True
        self.exit_diagnostic = {"scans": [scan.exit_check() for scan in scans]}
        if before is not None:
            self.exit_diagnostic["before"] = before
        if after is not None:
            self.exit_diagnostic["after"] = after
        return False

    def observation_exit(self, *, rescan):
        self.exit_diagnostic = None
        if self._check_exit(rescan=rescan):
            return ProcessExit.EXITED, []
        # An earlier positive witness still occupies the slot when a later
        # identity lookup cannot establish its exit.
        remaining = [{**member, "exit_state": state.name.lower()} for member in self._verified
                     if (state := process_exit_state(member)) is not ProcessExit.EXITED]
        return (ProcessExit.ALIVE if remaining else ProcessExit.UNKNOWN), remaining


class DarwinStdioProcess(subprocess.Popen):
    def _get_handles(self, stdin, stdout, stderr):
        if (stdin, stdout, stderr) != (subprocess.PIPE,) * 3:
            return super()._get_handles(stdin, stdout, stderr)
        # Supply the POSIX descriptor pairs while leaving Popen in charge of
        # wrapping the parent streams and closing both sets on launch failure.
        parent = gettempdir()
        if len(os.fsencode(parent)) > 65:  # Leave room in Darwin's 104-byte sun_path.
            parent = "/tmp"
        with ExitStack() as streams:
            with TemporaryDirectory(prefix="cs", dir=parent) as root:
                local_in, remote_in = self._stream_pair(root, streams, sending=True)
                local_out, remote_out = self._stream_pair(root, streams)
                local_err, remote_err = self._stream_pair(root, streams)
            return tuple(stream.detach() for stream in (remote_in, local_in, local_out, remote_out, local_err, remote_err))

    @staticmethod
    def _stream_pair(root, streams, *, sending=False):
        # Unlike Darwin anonymous pipe handles, the bound addresses remain
        # distinguishable after unlink and after the opposite endpoint exits.
        path = os.path.join(root, token_hex(8))
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            remote = streams.enter_context(socket.socket(socket.AF_UNIX, socket.SOCK_STREAM))
            listener.bind(path + "l")
            listener.listen(1)
            remote.bind(path + "r")
            remote.connect(path + "l")
            local = streams.enter_context(listener.accept()[0])
            os.unlink(path + "l")
            os.unlink(path + "r")
            (remote if sending else local).shutdown(socket.SHUT_WR)
            return local, remote
