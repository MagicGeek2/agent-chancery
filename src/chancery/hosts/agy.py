"""Antigravity's native background command and its original stdio owner."""

from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
from threading import Lock
from time import monotonic

from chancery.common import dumps
from chancery.native.process import process_identity
from chancery.state import _flock_try, _open_private
from .render import WATCH_REHANG, notification_entry, wait_entry


_NATIVE_COMMANDS = frozenset({"agy", "antigravity-cli"})
_SESSION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}\Z")


def session_id():
    value = os.environ.get("ANTIGRAVITY_CONVERSATION_ID", "")
    return value if _SESSION_ID.fullmatch(value) else None


def native_owner():
    """Identify the nearest native CLI ancestor without inspecting its arguments or environment."""
    try:
        snapshot = subprocess.check_output(["/bin/ps", "-axo", "pid=,ppid=,comm="], text=True, timeout=.5)
        parents = {}
        for line in snapshot.splitlines():
            fields = line.split(maxsplit=2)
            if len(fields) == 3 and fields[0].isdigit() and fields[1].isdigit():
                parents[int(fields[0])] = int(fields[1]), Path(fields[2]).name
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return None
    pid = os.getppid()
    seen = set()
    while pid > 1 and pid in parents and pid not in seen:
        seen.add(pid)
        parent, command = parents[pid]
        if command in _NATIVE_COMMANDS:
            return process_identity(pid)
        pid = parent
    return None


def _lease_path(root, connection):
    return Path(root) / "locks" / ("agy-origin-" + sha256(connection.encode()).hexdigest())


class Connection:
    def __init__(self, root, connection_id):
        self._path = _lease_path(root, connection_id)
        self._lock = Lock()
        self._fd = None
        self._context = None
        self._checked = False
        self._owner_checked = False
        self._owner = None

    def _native_owner(self):
        if not self._owner_checked:
            self._owner = native_owner()
            self._owner_checked = True
        return self._owner

    def owner(self):
        with self._lock:
            return self._native_owner()

    def open(self):
        with self._lock:
            if not self._checked:
                self._checked = True
                if (owner := self._native_owner()) is not None:
                    fd = _open_private(self._path, os.O_RDWR | os.O_CREAT)
                    try:
                        if _flock_try(fd):
                            self._context = dumps(owner, sort_keys=True)
                            self._fd, fd = fd, None
                    finally:
                        if fd is not None:
                            os.close(fd)
            return self._context

    @property
    def context(self):
        with self._lock:
            return self._context

    def close(self):
        with self._lock:
            self._checked = True
            self._context = None
            if self._fd is not None:
                os.close(self._fd)
                self._fd = None
                return True
            return False


def matches_owner(context):
    return bool(context) and json.loads(context) == native_owner()


@contextmanager
def origin_alive(root, connection):
    try:
        fd = _open_private(_lease_path(root, connection), os.O_RDONLY)
    except FileNotFoundError:
        yield lambda: False
        return
    try:
        # Probe with a shared lock so a probe that finds the origin gone
        # cannot make other watchers mistake it for the origin's exclusive lease.
        yield lambda: not _flock_try(fd, fcntl.LOCK_SH)
    finally:
        os.close(fd)


def receiver_path(root, ticket):
    return Path(root) / "locks" / ("native-watch-" + sha256(ticket.encode()).hexdigest())


def watch_alive(root, ticket):
    try:
        fd = _open_private(receiver_path(root, ticket), os.O_RDONLY)
    except OSError:
        return False
    try:
        if _flock_try(fd, fcntl.LOCK_SH):
            return False
        lease = json.loads(os.read(fd, 1024))
        return monotonic() < lease["deadline"] and process_identity(lease["process"]["pid"]) == lease["process"]
    except (OSError, ValueError, KeyError, TypeError):
        return False
    finally:
        os.close(fd)


def receipt(ref, row, command, state_dir, kinds, *, claim=None, status=None):
    ticket = row["ticket"]
    watch_arg = f"{ticket}.{claim}" if claim else ticket
    argv = [str(command), "hook", "watch", "--state-dir", str(state_dir), "--ticket", watch_arg]
    active = row["state"] == "active"
    return {
        "mode": "event_wake", "host": "agy", "state": row["state"],
        "bound": active, "can_end_turn": active and watch_alive(state_dir, ticket),
        "ticket": ticket, "events": list(kinds), "read": wait_entry(ref),
        **({"status_read": notification_entry(f"{ticket}.status.{status}")} if status else {}),
        "host_action": {"tool": "run_command", "arguments": {"CommandLine": shlex.join(argv), "WaitMsBeforeAsync": 500}},
        "hint": "在原 Antigravity 对话启动后台命令。确认已在后台运行后即可结束本轮。 " + WATCH_REHANG,
    }
