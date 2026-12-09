"""Evidence of an unclean exit from a Claude notification watch."""

from contextlib import contextmanager
from dataclasses import dataclass
import json
import os
import sqlite3
from threading import Event, Thread
from uuid import uuid4

from chancery.state import _flock_try, _open_private
from . import READ_WRITE_TIMEOUT, wake_plan

WATCH_RECHECK_SECONDS = 1.0


@contextmanager
def lease(state, ticket, *, handoff=False, create=True):
    suffix = ".handoff" if handoff else ""
    path = state.root / "locks" / f"host-{ticket}{suffix}.lock"
    try:
        fd = _open_private(path, os.O_RDWR | (os.O_CREAT if create else 0))
    except FileNotFoundError:
        if create:
            raise
        yield None
        return
    try:
        yield fd if _flock_try(fd) else None
    finally:
        os.close(fd)


def abandoned_marker(state, subscription, owner_fd):
    # A normal owner clears its marker under the primary lock before leaving.
    # A prior marker plus two free leases proves an unclean exit with no standby.
    marker = os.pread(owner_fd, 16, 0)
    if len(marker) != 16:
        return
    with lease(state, subscription["ticket"], handoff=True) as spare:
        if spare is None:
            return
    return marker.hex()


def note_loss(state, subscription, marker, via):
    if marker == json.loads(subscription["binding_json"]).get("watch_loss_marker"):
        return
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        wake_plan.record_loss(db, subscription, marker, via)


@dataclass
class WatchLease:
    orderly_exit: bool = False


@contextmanager
def owner(state, subscription, *, tracked, reconcile):
    with lease(state, subscription["ticket"]) as fd:
        if fd is None:
            yield None
            return
        holder = WatchLease()
        if tracked:
            if orphan := abandoned_marker(state, subscription, fd):
                reconcile(lambda: note_loss(state, subscription, orphan, "hook"))
            marker = uuid4().bytes
            if os.pwrite(fd, marker, 0) != len(marker):
                raise OSError("Could not record the Claude watch lease")
            state.changes.publish()
        yield holder
        if tracked and holder.orderly_exit:
            os.ftruncate(fd, 0)
    if tracked:
        state.changes.publish()


def inspect(state, subscription, *, via):
    ticket = subscription["ticket"]
    with lease(state, ticket, create=False) as fd:
        if fd is None:
            return (state.root / "locks" / f"host-{ticket}.lock").exists()
        marker = abandoned_marker(state, subscription, fd)
        if not marker:
            # An outstanding standby lease may still move into the primary slot.
            return len(os.pread(fd, 16, 0)) == 16
    if marker == json.loads(subscription["binding_json"]).get("watch_loss_marker"):
        return False
    # Wait for SQLite without holding a watch lease. A new owner may repair
    # the gap in the meantime, so verify the same abandoned marker again.
    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
        with lease(state, ticket, create=False) as fd:
            if fd is not None and abandoned_marker(state, subscription, fd) == marker:
                wake_plan.record_loss(db, subscription, marker, via)


class Monitor:
    def __init__(self, state, connection_id):
        self.state = state
        self.connection_id = connection_id
        self._stop = Event()
        self._wake = Event()
        self._unsubscribe = None
        self._thread = Thread(target=self._run, name="claude-watch-liveness", daemon=True)

    def start(self):
        self._unsubscribe = self.state.changes.subscribe(self._wake.set)
        try:
            self._thread.start()
        except BaseException:
            self.stop()
            raise

    def stop(self):
        self._stop.set()
        if self._unsubscribe is not None:
            unsubscribe, self._unsubscribe = self._unsubscribe, None
            unsubscribe()
        self._wake.set()
        if self._thread.is_alive():
            self._thread.join(1)

    def _run(self):
        while not self._stop.is_set():
            self._wake.clear()
            pending = False
            try:
                with self.state.read() as db:
                    subscriptions = wake_plan.subscriptions(db, connection_id=self.connection_id)
                for sub in subscriptions:
                    if self._stop.is_set():
                        return
                    try:
                        pending |= bool(inspect(self.state, sub, via="monitor"))
                    except (OSError, sqlite3.Error, RuntimeError):
                        pending = True
            except (OSError, sqlite3.Error, RuntimeError):
                pending = True
            if not self._stop.is_set():
                self._wake.wait(WATCH_RECHECK_SECONDS if pending else None)
