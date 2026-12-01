"""Test-only stops at stdlib write boundaries for the installed CLI process."""

import faulthandler
import json
import os
import re
import signal
import sqlite3
import subprocess
import time
from pathlib import Path
from urllib.parse import unquote, urlsplit


ARM = os.environ.get("CHANCERY_TEST_JOURNAL_CUT")
EXIT_AT_CUT = 77


def armed():
    if ARM is None:
        return None
    try:
        return json.loads(Path(ARM).read_bytes())
    except FileNotFoundError:
        return None


def record_witness(cut, **witness):
    path = Path(cut["witness"])
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps({"point": cut["point"], **witness}), encoding="utf-8")
    temporary.replace(path)


def stop(cut, **witness):
    record_witness(cut, **witness)
    os._exit(EXIT_AT_CUT)


_fsync = os.fsync
_synced_for_commit = False


def interrupt_fsync(fd):
    global _synced_for_commit
    cut = armed()
    if not cut or "journal" not in cut:
        return _fsync(fd)
    opened = os.fstat(fd)
    try:
        journal = os.stat(cut["journal"])
    except FileNotFoundError:
        return _fsync(fd)
    offset = cut["offset"]
    if not os.path.samestat(opened, journal) or opened.st_size <= offset:
        return _fsync(fd)

    if cut["point"] == "torn_append":
        # Preserve exactly the previous members and part of the new member.
        boundary = offset + max(1, (opened.st_size - offset) // 2)
        os.ftruncate(fd, boundary)
        stop(cut, size=boundary, offset=offset)
    _fsync(fd)
    if cut["point"] == "after_fsync":
        stop(cut, size=opened.st_size, offset=offset)
    if cut["point"] == "before_sqlite_commit":
        _synced_for_commit = True
    if cut["point"] == "hold_after_fsync":
        record_witness(cut, size=opened.st_size, offset=offset)
        release = Path(cut["release"])
        deadline = time.monotonic() + 6
        while not release.exists():
            if time.monotonic() >= deadline:
                os._exit(EXIT_AT_CUT + 1)
            time.sleep(0.005)


_connect = sqlite3.connect
_commit = re.compile(r"^(?:COMMIT|END)\b", re.IGNORECASE)
_terminal_write = re.compile(r'\b(?:UPDATE|INTO)\s+(?:OR\s+\w+\s+)?["\x60\[]?turn\b', re.IGNORECASE)


def watch_database(database, *args, **kwargs):
    connection = _connect(database, *args, **kwargs)
    location = os.fsdecode(database)
    if location.startswith("file:"):
        location = unquote(urlsplit(location).path)
    stat_path = Path(location).resolve()
    if stat_path.name != "state.sqlite3" or stat_path.parent.name != "store":
        return connection
    terminal_update = False

    def before_statement(sql):
        nonlocal terminal_update
        command = sql.lstrip()
        if command.upper().startswith(("BEGIN", "ROLLBACK")):
            terminal_update = False
        elif _terminal_write.search(command) and "terminal_kind" in command.lower():
            terminal_update = True
        elif _commit.match(command):
            if terminal_update and _synced_for_commit:
                cut = armed()
                if cut and cut["point"] == "before_sqlite_commit":
                    stop(cut, size=Path(cut["journal"]).stat().st_size, offset=cut["offset"])
            terminal_update = False

    connection.set_trace_callback(before_statement)
    return connection


class PromptWriter:
    def __init__(self, stream):
        self.stream = stream
        self.buffer = b""

    def __getattr__(self, name):
        return getattr(self.stream, name)

    def write(self, payload):
        count = self.stream.write(payload)
        self.after_write(payload[:count])
        return count

    def after_write(self, fragment):
        cut = armed()
        if not cut or cut["point"] != "after_prompt_write":
            return
        self.buffer += fragment.encode("utf-8") if isinstance(fragment, str) else bytes(fragment)
        while b"\n" in self.buffer:
            line, self.buffer = self.buffer.split(b"\n", 1)
            frame = json.loads(line)
            if frame.get("method") == "session/prompt":
                self.stream.flush()
                stop(cut, native_id=frame["id"], method=frame["method"])


_popen_init = subprocess.Popen.__init__
_pipes = {}
_write = os.write


def observe_prompt_pipe(process, args, *positions, **options):
    _popen_init(process, args, *positions, **options)
    if isinstance(args, (list, tuple)) and Path(args[0]).name in {"kimi", "dsh"} and process.stdin:
        pipe = PromptWriter(process.stdin)
        _pipes[pipe.fileno()] = pipe
        process.stdin = pipe


def write_pipe(fd, data):
    count = _write(fd, data)
    pipe = _pipes.get(fd)
    if pipe is not None and not pipe.closed:
        pipe.after_write(data[:count])
    return count


if ARM is not None:
    os.fsync = interrupt_fsync
    os.write = write_pipe
    sqlite3.connect = watch_database
    subprocess.Popen.__init__ = observe_prompt_pipe

if stack_file := os.environ.get("CHANCERY_TEST_STACK_DUMP"):
    _stacks = open(stack_file, "ab", buffering=0)
    faulthandler.register(signal.SIGUSR1, file=_stacks, all_threads=True)

if capture_dir := os.environ.get("CHANCERY_TEST_SLOW_READ_CAPTURE"):
    from slow_read_capture import install_server_capture

    install_server_capture(capture_dir)
