"""Offline Codex queue CLI and a host-side simulation of consuming an item."""

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import sys
from time import monotonic, sleep
from uuid import uuid4


CONTROL = "CHANCERY_OFFLINE_CODEX_CONTROL"


def connect(home):
    home = Path(home)
    home.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(home / "offline-queue.sqlite")
    db.execute("CREATE TABLE IF NOT EXISTS queue (id TEXT PRIMARY KEY, thread TEXT, text TEXT, taken INTEGER)")
    return db


def enqueue(db, thread, text):
    identity = str(uuid4())
    with db:
        db.execute("INSERT INTO queue VALUES (?, ?, ?, 0)", (identity, thread, text))
    return identity


def take(db, identity):
    with db:
        changed = db.execute("UPDATE queue SET taken=1 WHERE id=? AND taken=0", (identity,)).rowcount
    assert changed == 1, identity


def rows(db, thread):
    return db.execute("SELECT id, text FROM queue WHERE thread=? AND taken=0 ORDER BY rowid", (thread,)).fetchall()


def _log(control, kind, home, **details):
    record = json.dumps({"kind": kind, "home": str(home), **details}, ensure_ascii=False) + "\n"
    fd = os.open(control / "events.jsonl", os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600)
    try:
        os.write(fd, record.encode("utf-8"))
    finally:
        os.close(fd)


def main(args):
    control = Path(os.environ[CONTROL])
    home = Path(os.environ["CODEX_HOME"])
    if args[:1] != ["queue"]:
        _log(control, "unexpected_command", home, argv=args)
        return 2
    parser = argparse.ArgumentParser(prog="offline codex queue")
    parser.add_argument("--thread", required=True)
    parser.add_argument("--message", required=True)
    parsed = parser.parse_args(args[1:])
    with closing(connect(home)) as db:
        identity = enqueue(db, parsed.thread, parsed.message)
    _log(control, "enqueue", home, thread=parsed.thread, message=parsed.message, id=identity)
    mode = (control / "mode").read_text(encoding="utf-8")
    if mode == "lost":
        return 1
    if mode == "delayed-receipt":
        time_started = monotonic()
        while monotonic() - time_started < 2.5:
            if monotonic() - time_started >= .95 and (control / "allow-receipt").is_file():
                break
            sleep(.01)
    if mode == "invalid-utf8":
        sys.stdout.buffer.write(b"\xff" * 4096)
        return 0
    thread = str(uuid4()) if mode == "wrong-thread" else parsed.thread
    print(f"Queued message {identity} for thread {thread}.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
