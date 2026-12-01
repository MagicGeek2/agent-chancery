"""Measure the time between the online SQLite grant and commit or rollback."""

from pathlib import Path
from time import monotonic_ns
from traceback import extract_stack

from chancery.state import State


WRITE_HOLD_LIMIT_NS = 1_000_000_000


class _TimedConnection:
    def __init__(self, db, record):
        self._db = db
        self._record = record
        self._started = None

    def __getattr__(self, name):
        return getattr(self._db, name)

    def __enter__(self):
        self._db.__enter__()
        return self

    def __exit__(self, *error):
        try:
            return self._db.__exit__(*error)
        finally:
            self._finished()

    def execute(self, sql, *args, **kwargs):
        try:
            result = self._db.execute(sql, *args, **kwargs)
            if sql == "BEGIN IMMEDIATE":
                self._started = monotonic_ns()
            return result
        finally:
            self._finished()

    def executemany(self, *args, **kwargs):
        try:
            return self._db.executemany(*args, **kwargs)
        finally:
            self._finished()

    def commit(self):
        try:
            return self._db.commit()
        finally:
            self._finished()

    def rollback(self):
        try:
            return self._db.rollback()
        finally:
            self._finished()

    def close(self):
        try:
            return self._db.close()
        finally:
            self._record_duration()

    def _finished(self):
        # A RAISE(ROLLBACK) trigger can release the writer inside execute.
        if self._started is not None and not self._db.in_transaction:
            self._record_duration()

    def _record_duration(self):
        if self._started is None:
            return
        held = monotonic_ns() - self._started
        self._started = None
        site = ""
        if held > WRITE_HOLD_LIMIT_NS:
            site = " ".join(f"{Path(frame.filename).name}:{frame.lineno}({frame.name})"
                            for frame in extract_stack(limit=16)[:-1])
        self._record(held, site)


def install(path=None, *, samples=None):
    if (path is None) == (samples is None):
        raise ValueError("Supply either a write duration log or an in-process list")
    original = State._connect
    if samples is None:
        log = Path(path)

        def record(held, site):
            with log.open("a", encoding="utf-8") as stream:
                print(held, site, file=stream)
    else:
        def record(held, site):
            samples.append((held, site))

    def connect(self, *, read_only=False, timeout=None, reusable=False):
        db = original(self, read_only=read_only, timeout=timeout, reusable=reusable)
        # _open_generation initializes or upgrades with the maintenance
        # lock exclusively held. Normal service writes start after it returns.
        if read_only or self._idle is None:
            return db
        return _TimedConnection(db, record)

    def restore():
        State._connect = original

    State._connect = connect
    return restore


def check(samples):
    if samples:
        longest, site = max(samples)
        print(f"SQLite writer: {len(samples)} transactions, max {longest / 1e6:.3f} ms")
        assert longest <= WRITE_HOLD_LIMIT_NS, f"SQLite held for {longest / 1e6:.3f} ms at {site}"
