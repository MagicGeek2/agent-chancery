"""Track native process identities and retire Codex observation slots."""

from contextlib import ExitStack
from ctypes import (
    CDLL, POINTER, Structure, byref, c_char, c_char_p, c_int, c_long, c_short, c_size_t, c_ubyte,
    c_uint32, c_uint64, c_void_p, create_string_buffer, get_errno, set_errno, sizeof,
)
from dataclasses import dataclass, field
from enum import Enum, auto
import errno
from functools import cache
from hashlib import sha256
import os
from pathlib import Path
import plistlib
import re
from secrets import token_hex
import signal
import socket
from socket import AF_UNIX
from stat import S_ISFIFO
import subprocess
import sys
from tempfile import TemporaryDirectory, gettempdir
from threading import Lock
from time import monotonic, sleep, time_ns
from uuid import UUID

def stop_probe_group(process: subprocess.Popen) -> None:
    """Stop a disposable, private session before reaping its group leader."""
    if process.returncode is None:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


class _DarwinBSDInfo(Structure):
    # struct proc_bsdinfo from sys/proc_info.h, with unused fields grouped by width.
    _fields_ = [
        ("flags", c_uint32), ("status", c_uint32), ("xstatus", c_uint32), ("pid", c_uint32),
        ("ppid", c_uint32), ("uid", c_uint32), ("other_credentials", c_uint32 * 6),
        ("names", c_char * 48), ("files_group_and_tty", c_uint32 * 6),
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


class _DarwinTimeval(Structure):
    _fields_ = [("sec", c_long), ("usec", c_int)]


class _DarwinUtmpx(Structure):
    # struct utmpx from Darwin utmpx.h. Only the record type and time are read.
    _fields_ = [
        ("user_id_line", c_char * 292), ("pid", c_int), ("kind", c_short),
        ("time", _DarwinTimeval), ("host", c_char * 256), ("reserved", c_uint32 * 16),
    ]


class _DarwinStatfs(Structure):
    # Darwin's 64-bit inode ABI, struct statfs from sys/mount.h.
    _fields_ = [
        ("block_and_io_sizes", c_uint32 * 2), ("block_and_file_counts", c_uint64 * 5),
        ("fsid", c_int * 2), ("owner", c_uint32), ("type", c_uint32),
        ("flags", c_uint32), ("subtype", c_uint32), ("filesystem", c_char * 16),
        ("mount_point", c_char * 1024), ("mount_device", c_char * 1024),
        ("extended_and_reserved", c_uint32 * 8),
    ]


_MICROSECONDS = 1_000_000
_BOOT_RECORD_TOLERANCE_US = 2 * _MICROSECONDS
_ACCOUNTING_LOCK = Lock()


def _valid_timeval(sec: int, usec: int) -> bool:
    return type(sec) is int and sec > 0 and type(usec) is int and 0 <= usec < _MICROSECONDS


@dataclass(frozen=True)
class BootRecord:
    kind: str
    sec: int
    usec: int

    @property
    def timestamp_us(self) -> int:
        return self.sec * _MICROSECONDS + self.usec


@dataclass(frozen=True)
class BootHistory:
    """Kernel boot sample and accounting records in oldest-first order."""

    boot_uuid_sha256: str
    sec: int
    usec: int
    records: tuple[BootRecord, ...]

    @property
    def timestamp_us(self) -> int:
        return self.sec * _MICROSECONDS + self.usec

    def _reconciled(self) -> bool:
        if not _valid_timeval(self.sec, self.usec) or not self.records:
            return False
        if any(
            record.kind not in {"boot", "shutdown"} or not _valid_timeval(record.sec, record.usec)
            for record in self.records
        ):
            return False
        if any(
            right.timestamp_us <= left.timestamp_us or left.kind == right.kind == "shutdown"
            for left, right in zip(self.records, self.records[1:])
        ):
            return False
        latest = self.records[-1]
        return latest.kind == "boot" and abs(latest.timestamp_us - self.timestamp_us) <= _BOOT_RECORD_TOLERANCE_US

    def interval_at(self, timestamp_us: int) -> tuple[BootRecord, BootRecord] | None:
        """Find a strictly earlier, completed boot interval containing a receipt."""
        if type(timestamp_us) is not int or not self._reconciled():
            return None
        # Accounting defines the interval boundaries. The kernel sample only
        # reconciles the last accounting boot with the running system.
        for opened, closed in zip(self.records, self.records[1:]):
            if opened.kind == "boot" and opened.timestamp_us < timestamp_us < closed.timestamp_us:
                return opened, closed
        return None


def _canonical_uuid(value: str) -> str:
    parsed = UUID(value)
    if parsed.int == 0 or value.lower() != str(parsed):
        raise ValueError("Invalid system UUID")
    return str(parsed)


def _read_darwin_boot_records(libc) -> tuple[BootRecord, ...]:
    begin = libc.setutxent_wtmp
    begin.argtypes = [c_int]
    begin.restype = None
    next_record = libc.getutxent_wtmp
    next_record.argtypes = []
    next_record.restype = POINTER(_DarwinUtmpx)
    end = libc.endutxent_wtmp
    end.argtypes = []
    end.restype = None

    # The libc accounting iterator and its record storage are process-global.
    kinds = {2: "boot", 11: "shutdown"}  # BOOT_TIME, SHUTDOWN_TIME
    records = []
    with _ACCOUNTING_LOCK:
        begin(0)  # Native accounting order is most recent first.
        try:
            while True:
                set_errno(0)
                pointer = next_record()
                if not pointer:
                    if get_errno():
                        raise OSError(get_errno(), "Could not read Darwin boot accounting")
                    return tuple(reversed(records))
                entry = pointer.contents
                if kind := kinds.get(entry.kind):
                    records.append(BootRecord(kind, entry.time.sec, entry.time.usec))
        finally:
            end()


def read_boot_history() -> BootHistory | None:
    """Read a fresh Darwin boot UUID, kernel timeval and accounting history."""
    if sys.platform != "darwin":
        return None
    try:
        libc = CDLL(None, use_errno=True)
        sysctl = libc.sysctlbyname
        sysctl.argtypes = [c_char_p, c_void_p, POINTER(c_size_t), c_void_p, c_size_t]
        sysctl.restype = c_int

        def read(name, buffer):
            size = c_size_t(sizeof(buffer))
            if sysctl(name, byref(buffer), byref(size), None, 0) != 0 or size.value != sizeof(buffer):
                raise OSError("Unexpected Darwin sysctl response")

        def read_uuid():
            raw = create_string_buffer(37)
            read(b"kern.bootsessionuuid", raw)
            if raw.raw[-1:] != b"\0":
                raise ValueError("Unterminated boot UUID")
            return _canonical_uuid(raw.raw[:-1].decode("ascii"))

        before = read_uuid()
        boot = _DarwinTimeval()
        read(b"kern.boottime", boot)
        if before != read_uuid() or not _valid_timeval(boot.sec, boot.usec):
            return None
        history = BootHistory(
            sha256(before.encode("ascii")).hexdigest(), boot.sec, boot.usec, _read_darwin_boot_records(libc),
        )
        if history._reconciled() and history.records[-1].timestamp_us <= time_ns() // 1000:
            return history
    except (AttributeError, OSError, ValueError):
        pass
    return None


def local_volume_identity(root: Path) -> dict | None:
    """Identify the internal, fixed Darwin volume containing the open root."""
    if sys.platform != "darwin":
        return None
    try:
        libc = CDLL(None, use_errno=True)
        # Intel retains a separate legacy fstatfs ABI.
        fstatfs = getattr(libc, "fstatfs$INODE64", None) or libc.fstatfs
        fstatfs.argtypes = [c_int, POINTER(_DarwinStatfs)]
        fstatfs.restype = c_int
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            mount = _DarwinStatfs()
            if fstatfs(fd, byref(mount)) != 0:
                return None
            device = os.fstat(fd).st_dev
        finally:
            os.close(fd)

        mnt_local, mnt_removable = 0x00001000, 0x00000200
        if not mount.flags & mnt_local or mount.flags & mnt_removable:
            return None
        node = mount.mount_device.decode("ascii")
        if not re.fullmatch(r"/dev/disk[0-9]+(?:s[0-9]+)*", node):
            return None
        raw = subprocess.run(
            ["/usr/sbin/diskutil", "info", "-plist", node], check=True, capture_output=True, timeout=2,
        ).stdout
        info = plistlib.loads(raw)
        filesystem = mount.filesystem.decode("ascii")
        if (
            not isinstance(info, dict)
            or info.get("Internal") is not True
            or info.get("RemovableMedia") is not False
            or info.get("Ejectable") is not False
            or info.get("VirtualOrPhysical") == "Virtual"
            or info.get("DeviceNode") != node
            or info.get("FilesystemType") != filesystem
            or not filesystem
            or info.get("MountPoint") != os.fsdecode(mount.mount_point)
            or not isinstance(uuid := info.get("VolumeUUID"), str)
        ):
            return None
        return {
            "filesystem": filesystem,
            "volume_uuid_sha256": sha256(_canonical_uuid(uuid).encode("ascii")).hexdigest(),
            "device": device,
            "local": bool(mount.flags & mnt_local),
            "internal": info["Internal"],
            "removable": info["RemovableMedia"],
        }
    except (AttributeError, OSError, ValueError, subprocess.SubprocessError, plistlib.InvalidFileException):
        return None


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
        info = _darwin_process_info(pid)
        return (_darwin_birth(info), info.status == 5) if info is not None else (None, False)  # SZOMB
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


def _darwin_process_info(pid):
    info = _DarwinBSDInfo()
    set_errno(0)
    count = _darwin_pidinfo()(pid, 3, 0, byref(info), sizeof(info))  # PROC_PIDTBSDINFO
    if count == 0 and get_errno() == errno.ESRCH:
        raise ProcessLookupError(pid)
    return info if count == sizeof(info) and info.pid == pid and info.start_seconds else None


def local_child_group_identity(pid):
    """Identify a same-user session leader while the caller holds its unreaped Popen."""
    try:
        if os.getpgid(pid) != pid or os.getsid(pid) != pid:
            return None
        if sys.platform == "darwin":
            if (info := _darwin_process_info(pid)) is None:
                return None
            birth, uid = _darwin_birth(info), info.uid
        elif sys.platform == "linux":
            birth, _ = _process_birth(pid)
            uid = Path(f"/proc/{pid}").stat().st_uid
        else:
            return None
    except (OSError, ValueError, IndexError):
        return None
    # Unlike a persisted identity this witness cannot outlive the parent
    # process. No boot or PID namespace probe is needed.
    return {"pid": pid, "pgid": pid, "birth": birth, "uid": uid} if birth and uid == os.geteuid() else None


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
def _host_identity():
    """A private, same-host witness that survives a reboot."""
    try:
        if sys.platform == "darwin":
            raw = subprocess.run(["/usr/sbin/ioreg", "-a", "-rd1", "-c", "IOPlatformExpertDevice"],
                                 check=True, capture_output=True, timeout=1).stdout
            hosts = [entry["IOPlatformUUID"] for entry in plistlib.loads(raw) if "IOPlatformUUID" in entry]
            value = hosts[0] if len(hosts) == 1 else None
        elif sys.platform == "linux":
            value = Path("/etc/machine-id").read_text(encoding="ascii").strip()
        else:
            return None
        if isinstance(value, str) and value:
            return sha256(f"chancery:{sys.platform}:{value}".encode()).hexdigest()
    except (OSError, subprocess.SubprocessError, ValueError, TypeError, plistlib.InvalidFileException):
        pass
    return None


def owned_process_identity(pid, descriptors=None):
    identity = process_group_identity(pid)
    if identity is None:
        return None
    if descriptors is not None:
        keys, stdout = _stdio_keys(descriptors)
        if not _holds_stdout(pid, stdout) or process_group_identity(pid) != identity:
            return None
        identity.update(stdio_keys=keys, stdout_key=stdout)
    return {**identity, "host": _host_identity()}


def owned_process_state(identity):
    if (not isinstance(identity, dict) or type(pid := identity.get("pid")) is not int or pid <= 0
            or type(identity.get("pgid")) is not int or identity["pgid"] != pid
            or not isinstance(identity.get("birth"), str) or not identity["birth"]
            or not isinstance(saved_scope := identity.get("scope"), str)):
        return ProcessExit.UNKNOWN
    if (scope := _process_scope()) is not None and saved_scope != scope:
        old, new = saved_scope.split(":"), scope.split(":")
        if (min(len(old), len(new)) >= 2 and old[0] == new[0] and old[1] and old[1] != new[1]
                and (host := _host_identity()) is not None and host == identity.get("host")):
            return ProcessExit.EXITED
    if process_group_has_exited(identity):
        if key := identity.get("stdout_key"):
            # A Codex launcher can hand stdio off to a different process group.
            keys = identity.get("stdio_keys")
            if not isinstance(keys, list) or key not in keys:
                return ProcessExit.UNKNOWN
            tracker = StdioProcessTracker(identity, keys, key, stdout_witnessed=True)
            observed, _ = tracker.observation_exit(rescan=True)
            if observed is not ProcessExit.EXITED:
                return ProcessExit.UNKNOWN
        return ProcessExit.EXITED
    current = process_group_identity(pid)
    if current is not None and current == {key: identity[key] for key in ("pid", "pgid", "scope", "birth")}:
        if (key := identity.get("stdout_key")) and not _holds_stdout(pid, key):
            return ProcessExit.UNKNOWN
        return ProcessExit.ALIVE
    return ProcessExit.UNKNOWN


def writer_launch_identity(pid, descriptors):
    """Save the private stdio endpoints while the launching service still owns them."""
    launcher = owned_process_identity(pid)
    if launcher is None:
        return None
    keys, stdout = _stdio_keys(descriptors)
    return {**launcher, "stdio": {"keys": keys, "stdout_key": stdout}} if stdout else launcher


def _current_group(member):
    if process_exit_state(member) is not ProcessExit.ALIVE:
        return None
    try:
        pid = member["pid"]
        group = os.getpgid(pid), os.getsid(pid)
        if process_exit_state(member) is ProcessExit.ALIVE:
            return group
    except OSError:
        pass
    return None


def snapshot_writer_processes(launcher):
    """Bind the launched transport and its witnessed group members to a prompt."""
    if launcher is None or (stdio := launcher.get("stdio")) is None:
        return launcher
    sid = launcher["pid"]
    descendants = process_descendants(sid)
    members = []
    for pid in descendants or ():
        member = process_identity(pid)
        group = _current_group(member)
        if group is None:
            continue
        pgid, session = group
        if session != sid:
            # A detached child has its own private session only when its
            # identity still matches the original endpoint and its own group.
            if pid != pgid or pid != session or not _holds_stdout(pid, stdio["stdout_key"]):
                continue
            if _current_group(member) != group:
                continue
        members.append({**member, "pgid": pgid, "sid": session})
    if descendants is None or _current_group(launcher) != (sid, sid):
        return launcher
    return {**launcher, "stdio": {**stdio, "members": members}}


def _holds_stdout(pid, key):
    try:
        return bool(key) and _process_pipe_key(pid, 1) == key
    except (OSError, ValueError, IndexError, AttributeError):
        return False


def _live_writer_groups(identity):
    if not isinstance(identity, dict):
        return {}
    stdio = identity.get("stdio")
    if stdio is None:
        # Older Codex records bound the launcher to its private stdout.
        # ACP launcher-only records do not identify the original writer.
        return ({identity["pgid"]: identity | {"sid": identity["pid"]}}
                if identity.get("stdout_key") and owned_process_state(identity) is ProcessExit.ALIVE else {})
    if _scoped_pid(identity) is None or identity.get("pgid") != identity["pid"]:
        return {}
    launcher = identity | {"sid": identity["pid"]}
    groups = {}
    own_group = os.getpgrp()
    for member in (launcher, *stdio.get("members", ())):
        pgid, sid = member["pgid"], member["sid"]
        if pgid != own_group and pgid not in groups and _current_group(member) == (pgid, sid):
            groups[pgid] = member
    return groups


def writer_needs_exit_census(identity):
    if not isinstance(identity, dict) or not isinstance(stdio := identity.get("stdio"), dict):
        return False
    keys, stdout = stdio.get("keys"), stdio.get("stdout_key")
    return ("members" not in stdio and isinstance(keys, list) and all(isinstance(key, str) for key in keys)
            and isinstance(stdout, str) and stdout in keys)


def native_writer_state(identity):
    if not isinstance(identity, dict):
        return ProcessExit.UNKNOWN
    stdio = identity.get("stdio")
    if stdio is None:
        return owned_process_state(identity) if identity.get("stdout_key") else ProcessExit.UNKNOWN
    if not isinstance(stdio, dict) or "members" in stdio and not isinstance(stdio["members"], list):
        return ProcessExit.UNKNOWN
    if identity.get("scope") != _process_scope():
        return owned_process_state(identity)  # Includes a verified same-host reboot.
    if _live_writer_groups(identity):
        return ProcessExit.ALIVE
    keys, stdout = stdio.get("keys"), stdio.get("stdout_key")
    if (not isinstance(keys, list) or not all(isinstance(key, str) for key in keys)
            or not isinstance(stdout, str) or stdout not in keys):
        return ProcessExit.UNKNOWN
    members = stdio.get("members")
    if members is None:
        # A launch receipt can identify the private endpoints without a member snapshot.
        # Recheck all possible holders once the original launch group is gone.
        if not process_group_has_exited(identity):
            return ProcessExit.UNKNOWN
    else:
        if any(not process_has_exited(member) for member in members):
            return ProcessExit.UNKNOWN
        if any(not process_group_absent(pgid) for pgid in {member["pgid"] for member in members}):
            return ProcessExit.UNKNOWN
    # Confirm the launch group did not leave an unrecorded stdio holder behind.
    tracker = StdioProcessTracker(identity, keys, stdout, stdout_witnessed=True)
    result, _ = tracker.observation_exit(rescan=True)
    return result if members is None or result is ProcessExit.EXITED else ProcessExit.UNKNOWN


def stop_owned_process(identity, *, timeout=1):
    groups = _live_writer_groups(identity)
    if not groups:
        return native_writer_state(identity), False
    sent = False
    own_session = os.getsid(0)
    for pgid, member in groups.items():
        sid = member["sid"]
        if sid == own_session or _current_group(member) != (pgid, sid):
            continue
        try:
            os.killpg(pgid, signal.SIGKILL)
            sent = True
        except OSError:
            continue
    deadline = monotonic() + timeout
    while (status := native_writer_state(identity)) is not ProcessExit.EXITED and monotonic() < deadline:
        sleep(.02)
    return status, sent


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


def process_descendants(pid):
    try:
        snapshot = subprocess.check_output(["ps", "-axo", "pid=,ppid="], text=True, timeout=0.5)
        parents = dict(tuple(map(int, row.split())) for row in snapshot.splitlines() if row.strip())
    except (OSError, subprocess.SubprocessError, ValueError):
        return None
    if pid not in parents:
        return None
    children = {}
    for child, parent in parents.items():
        children.setdefault(parent, set()).add(child)
    return {child: parents[child] for child in sorted(_descendants(pid, lambda parent: children.get(parent, set())))}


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

    def remember_member(self, member, *, verified=False):
        if member not in self.members:
            self.members.append(member)
        if verified and member not in self.verified:
            self.verified.append(member)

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


def _anchored_session_member(member, launcher, anchor):
    sid = launcher["pid"]
    return ((member["pid"] != sid or member["birth"] == launcher["birth"])
            and _verified_session_member(member, sid) and _verified_session_member(anchor, sid))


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
    candidates = []
    unreadable = changed = False
    # Preserve positively identified session members before descriptor reads
    # can exhaust the census budget. Check the anchor again alongside each
    # member to avoid adopting a session by its numeric ID alone.
    for pid in sorted((all_pids | peers) - {os.getpid()}):
        if _deadline_reached(deadline):
            result.expire(pid=pid)
            return result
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
        if in_session or pid in peers:
            candidates.append((pid, in_session))
        if in_session and anchor is not None:
            member = process_identity(pid)
            if member is not None and _anchored_session_member(member, launcher, anchor):
                result.remember_member(member, verified=True)

    for pid, in_session in candidates:
        if _deadline_reached(deadline):
            result.expire(pid=pid)
            break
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
        try:
            checked_birth, exited = _process_birth(pid)
        except ProcessLookupError as exc:
            # A witnessed endpoint can outlive its holder in a process not
            # yet listed by this census. Preserve the doubt for this decision.
            absent = _pid_absent(pid)
            if matches or related or not absent:
                unreadable = True
                reason = "matched_holder_disappeared" if matches and absent else "candidate_birth_unreadable"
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
            result.note("candidate_birth_unreadable", pid=pid, fd=matched_fd, phase="after", error=exc)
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
                result.remember_member(member)
            if matches or related:
                unreadable = True
                result.note("associated_process_exited_during_scan", pid=pid, fd=matched_fd)
            else:
                changed = True
                result.note("candidate_exited_during_scan", pid=pid)
            continue
        if not in_session and not matches:
            continue
        verified_stdio = stable_fds and bool(matches)
        verified_member = verified_stdio
        if (not verified_member and in_session and anchor is not None and member not in result.verified):
            # A process whose identity was briefly unreadable can still be
            # verified when the descriptor walk reaches it.
            verified_member = _anchored_session_member(member, launcher, anchor)
        result.remember_member(member, verified=verified_member)
        unreadable |= not stable_fds
        if not stable_fds:
            result.note("matched_descriptor_changed", pid=pid, fd=matched_fd)
        elif matches and census.unreadable:
            result.note("matching_stdio_endpoint", pid=pid, fd=matched_fd)
        if verified_stdio and stdout_key in matches.values():
            result.stdout_members.append(member)
    if _deadline_reached(deadline):
        result.expire()
    else:
        result.complete = not (changed or unreadable)
        result.retryable = changed and not unreadable
    return result


class StdioProcessTracker:
    """Track the launcher and witnessed stdio holders for one observation slot."""

    def __init__(self, launcher, keys, stdout_key, *, stdout_witnessed=False):
        self._launcher = launcher
        self._keys = set(keys)
        self._stdout_key = stdout_key
        self._members = []
        self._pending = []
        self._verified = [{key: launcher[key] for key in ("pid", "scope", "birth")}] if launcher else []
        self._stdout_witnessed = stdout_witnessed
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
                try:
                    local_in, remote_in = self._stream_pair(root, streams, sending=True)
                    local_out, remote_out = self._stream_pair(root, streams)
                    local_err, remote_err = self._stream_pair(root, streams)
                except PermissionError:
                    # Managed Darwin sandboxes can disallow local socket binding.
                    # Keep stdio usable. The tracker must verify or quarantine exit.
                    return super()._get_handles(stdin, stdout, stderr)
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
