"""Advisory state-root notifications. Readers always recheck durable state."""

from contextlib import suppress
import errno
from hashlib import sha256
import logging
from math import ceil
import os
from pathlib import Path
import select
import socket
import sqlite3
import stat
from threading import Lock, Thread, current_thread
from time import monotonic, time
from uuid import uuid4

from chancery.wakeup import WakePipe
from . import StateError, is_maintenance_pending_error, is_terminal_state_error

# One persistent SQLite reader per subscribed State repairs lost hints, writes
# from older binaries, and a writer dying between COMMIT and publish.
REVISION_RECHECK = 2.0
_STALE_PENDING_SECONDS = 60
_LOG = logging.getLogger(__name__)


class Changes:
    def __init__(self, state, *, root_id=None):
        self._state = state
        digest = sha256(os.fsencode(state.db_path))
        if root_id:
            digest.update(b"\0" + root_id.encode())
        # Keep endpoints outside the generation so older binaries can still
        # validate the private state tree, and keep Unix socket paths short.
        name = f"chancery-changes-{os.getuid()}-{digest.hexdigest()[:24]}"
        preferred = Path(os.environ.get("TMPDIR") or "/tmp")
        # On Darwin /tmp and /private/tmp can name the same FIFO. Sending
        # through both aliases echoes our own wake after the local callback.
        fallback = Path("/tmp")
        bases = ((preferred, fallback) if preferred.is_absolute()
                 and os.path.realpath(preferred) != os.path.realpath(fallback) else (fallback,))
        self._directories = tuple(base / name for base in bases)
        self._directory = self._directories[0]
        self._lock = Lock()
        self._callbacks = set()
        self._host_callbacks = set()
        self._thread = None
        self._closed = False
        self._retired = False
        self._endpoint = None
        self._socket = None
        self._fifo = None
        self._stop = None
        self._db = None
        self.backend = "inactive"

    @staticmethod
    def _private_directory(directory):
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o7077:
            raise PermissionError("Unsafe state notification directory")

    @staticmethod
    def _prune_pending(directory):
        cutoff = time() - _STALE_PENDING_SECONDS
        for pending in directory.glob("*.tmp"):
            with suppress(OSError):
                info = pending.lstat()
                if stat.S_ISFIFO(info.st_mode) and info.st_mtime < cutoff:
                    pending.unlink()

    def _register(self):
        for directory in self._directories:
            self._directory = directory
            for _ in range(2):
                try:
                    return self._register_in(directory)
                except FileNotFoundError:
                    # A peer can remove the now-empty directory after mkdir.
                    continue
                except OSError:
                    break
        return "compatibility_data_version"

    def _register_in(self, directory):
        directory.mkdir(mode=0o700, exist_ok=True)
        self._private_directory(directory)
        self._prune_pending(directory)
        key = uuid4().hex
        endpoint = directory / f"{key}.s"
        candidate = None
        bound = False
        try:
            candidate = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
            candidate.bind(str(endpoint))
            bound = True
            os.chmod(endpoint, 0o600)
            candidate.setblocking(False)
        except BaseException as exc:
            if candidate is not None:
                with suppress(OSError):
                    candidate.close()
            if bound:
                with suppress(OSError):
                    endpoint.unlink()
            if not isinstance(exc, OSError):
                raise
        else:
            self._socket, self._endpoint = candidate, endpoint
            return "unix_datagram"

        # A sandbox can forbid AF_UNIX bind but permit private named pipes.
        pending = directory / f"{key}.tmp"
        endpoint = pending.with_suffix(".f")
        os.mkfifo(pending, 0o600)
        try:
            fd = os.open(pending, os.O_RDWR | os.O_NONBLOCK | os.O_NOFOLLOW)
            try:
                pending.rename(endpoint)
            except BaseException:
                os.close(fd)
                raise
            self._fifo = fd
            self._endpoint = endpoint
        finally:
            with suppress(OSError):
                pending.unlink(missing_ok=True)
        return "compatibility_fifo"

    def subscribe(self, callback, *, host=False):
        callbacks = self._host_callbacks if host else self._callbacks
        cleanup = None
        stale_db = None
        retired = False
        try:
            with self._lock:
                if self._closed or self._retired:
                    return lambda: None
                callbacks.add(callback)
                if self._thread is None:
                    try:
                        self.backend = self._register()
                        if self.backend != "unix_datagram":
                            _LOG.info("State revision notification mode: %s", self.backend)
                        self._stop = WakePipe()
                        try:
                            revision = self._data_version()
                        except StateError as exc:
                            if is_terminal_state_error(exc):
                                _LOG.warning("State change listener unavailable after terminal state change: %s", exc)
                                callbacks.discard(callback)
                                self._retired = True
                                cleanup = self._detach_resources_locked()
                                self.backend = "inactive"
                                retired = True
                            else:
                                stale_db = self._detach_db_locked()
                                revision = None
                        except (OSError, sqlite3.Error):
                            stale_db = self._detach_db_locked()
                            revision = None
                        if not retired:
                            thread = Thread(target=self._listen, args=(revision, self._file_revision()),
                                            name="chancery-state-changes", daemon=True)
                            thread.start()
                            self._thread = thread
                    except BaseException:
                        callbacks.discard(callback)
                        cleanup = self._detach_resources_locked()
                        self.backend = "inactive"
                        raise
        finally:
            if stale_db is not None:
                self._close_detached(None, None, None, None, stale_db)
            if cleanup is not None:
                self._close_detached(*cleanup)
                with suppress(OSError):
                    self._private_directory(self._directory)
                    self._directory.rmdir()
        if retired:
            return lambda: None
        return lambda: self._unsubscribe(callbacks, callback)

    def _unsubscribe(self, callbacks, callback):
        with self._lock:
            callbacks.discard(callback)

    def _notify(self, *, host_only=False):
        with self._lock:
            callbacks = tuple(self._host_callbacks if host_only else self._host_callbacks | self._callbacks)
        for callback in callbacks:
            try:
                callback()
            except Exception:
                _LOG.exception("State revision listener failed")

    def publish(self, *, host_only=False):
        """Send best-effort hints after committing, or after releasing a file lease."""
        self._notify(host_only=host_only)
        hint = b"\1" if host_only else b"\0"
        sender = None
        def peers():
            for directory in self._directories:
                with suppress(OSError):
                    self._private_directory(directory)
                    yield from directory.iterdir()

        try:
            for peer in peers():
                if peer == self._endpoint:
                    continue
                try:
                    if peer.suffix == ".s":
                        if sender is None:
                            sender = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
                            sender.setblocking(False)
                        sender.sendto(hint, str(peer))
                    elif peer.suffix == ".f":
                        fd = os.open(peer, os.O_WRONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
                        try:
                            if stat.S_ISFIFO(os.fstat(fd).st_mode):
                                os.write(fd, hint)
                        finally:
                            os.close(fd)
                except OSError as exc:
                    # Full queues already contain a wakeup. A crashed listener
                    # no longer has a reader. The periodic check repairs drops.
                    if exc.errno in (errno.ECONNREFUSED, errno.ENXIO):
                        with suppress(OSError):
                            peer.unlink()
        finally:
            if sender is not None:
                sender.close()

    def _file_revision(self):
        # These directories also contain evidence written outside SQLite.
        # A writer can die without publishing a lease-release hint.
        revisions = []
        for path in (self._state.root / "locks", self._state.store / "pending-host"):
            try:
                revisions.append(path.stat().st_mtime_ns)
            except OSError:
                revisions.append(None)
        return tuple(revisions)

    def _data_version(self):
        self._state._verify_root()
        if self._db is None:
            self._db = self._state._connect(read_only=True, reusable=True)
        self._db.execute("BEGIN")
        try:
            version = self._db.execute("PRAGMA data_version").fetchone()[0]
            self._state._verify_database(self._db)
            return version
        finally:
            if self._db is not None and self._db.in_transaction:
                with suppress(sqlite3.Error):
                    self._db.execute("ROLLBACK")

    def _listen(self, revision, files):
        poller = select.poll()
        stop = self._stop.reader
        poller.register(stop, select.POLLIN)
        fd = self._socket.fileno() if self._socket is not None else self._fifo
        if fd is not None:
            poller.register(fd, select.POLLIN)
        recheck = monotonic() + REVISION_RECHECK
        try:
            while True:
                ready = dict(poller.poll(max(0, ceil((recheck - monotonic()) * 1000))))
                if stop in ready:
                    return
                hints = bytearray()
                if fd is not None and fd in ready:
                    try:
                        if ready[fd] & (select.POLLERR | select.POLLHUP | select.POLLNVAL):
                            raise OSError("Notification endpoint is no longer readable")
                        # Drain a bounded batch so stop and revision checks
                        # also run while multiple publishers are active.
                        if self._socket is not None:
                            for _ in range(64):
                                hints.extend(self._socket.recv(64))
                        else:
                            hints.extend(os.read(fd, 65536))
                    except BlockingIOError:
                        pass
                    except OSError as exc:
                        _LOG.warning("State notification endpoint failed, using revision polling: %s", exc)
                        poller.unregister(fd)
                        self._close_endpoint()
                        self.backend = "compatibility_data_version"
                        fd = None
                business = b"\0" in hints
                if business or monotonic() >= recheck:
                    current_files = self._file_revision()
                    changed = files != current_files
                    files = current_files
                    try:
                        current = self._data_version()
                        changed |= revision is None or current != revision
                        revision = current
                    except StateError as exc:
                        self._close_db()
                        revision = None
                        if is_terminal_state_error(exc):
                            _LOG.warning("Stopping state change listener after terminal state change: %s", exc)
                            with self._lock:
                                self._retired = True
                                self._callbacks.clear()
                                self._host_callbacks.clear()
                                self._thread = None
                                self.backend = "inactive"
                            return
                        changed = not is_maintenance_pending_error(exc)
                    except (OSError, sqlite3.Error):
                        self._close_db()
                        revision = None
                        changed = True
                    recheck = monotonic() + REVISION_RECHECK
                    if changed or business:
                        self._notify()
                        continue
                if b"\1" in hints:
                    self._notify(host_only=True)
        finally:
            if self._closed or self._retired:
                self._release_resources()
            else:
                self._close_db()

    def _detach_db_locked(self):
        db, self._db = self._db, None
        return db

    def _close_db(self):
        with self._lock:
            db = self._detach_db_locked()
        if db is not None:
            with suppress(OSError, sqlite3.Error):
                db.close()

    def _detach_resources_locked(self):
        sock, self._socket = self._socket, None
        fifo, self._fifo = self._fifo, None
        endpoint, self._endpoint = self._endpoint, None
        stop, self._stop = self._stop, None
        db = self._detach_db_locked()
        return sock, fifo, endpoint, stop, db

    @staticmethod
    def _close_detached(sock, fifo, endpoint, stop=None, db=None):
        if sock is not None:
            with suppress(OSError):
                sock.close()
        if fifo is not None:
            with suppress(OSError):
                os.close(fifo)
        if endpoint is not None:
            with suppress(OSError):
                endpoint.unlink()
        if stop is not None:
            with suppress(OSError):
                stop.close()
        if db is not None:
            with suppress(OSError, sqlite3.Error):
                db.close()

    def _close_endpoint(self):
        with self._lock:
            sock, self._socket = self._socket, None
            fifo, self._fifo = self._fifo, None
            endpoint, self._endpoint = self._endpoint, None
        self._close_detached(sock, fifo, endpoint)

    def _release_resources(self):
        with self._lock:
            detached = self._detach_resources_locked()
        self._close_detached(*detached)
        with suppress(OSError):
            self._private_directory(self._directory)
            self._directory.rmdir()

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._callbacks.clear()
            self._host_callbacks.clear()
            thread = self._thread
            if self._stop is not None:
                self._stop.wake()
        if thread is not None:
            if thread is current_thread():
                return  # The listener releases its own resources on exit.
            thread.join()
        self._release_resources()
