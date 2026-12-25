"""Run the background usage collector for pending ledger observations."""

import logging
from threading import Event, Thread

from chancery.state import StateError, is_maintenance_pending_error, is_terminal_state_error

from .modeb import scan_due


_LOG = logging.getLogger(__name__)
_SCAN_RETRY = 0.25
_MAINTENANCE_RETRY = 2.0


class Collector:
    """One background reader, woken after publication or by persistent retries."""

    def __init__(self, state, wake, stopped):
        self.state, self.wake, self.stopped = state, wake, stopped
        self._closing = Event()
        self._thread = Thread(target=self._run, name="chancery-usage", daemon=True)

    def __enter__(self):
        self._unsubscribe = self.state.changes.subscribe(self.wake.set)
        self._thread.start()
        return self

    def __exit__(self, *_):
        self._unsubscribe()
        self._closing.set()
        self.wake.set()
        self._thread.join()

    def _active(self):
        return not (self.stopped.is_set() or self._closing.is_set())

    def _run(self):
        while self._active():
            self.wake.clear()
            delay = _SCAN_RETRY
            try:
                delay = self.scan_once()
            except StateError as exc:
                if is_terminal_state_error(exc):
                    _LOG.warning("Stopping usage collector after terminal state change: %s", exc)
                    return
                if is_maintenance_pending_error(exc):
                    delay = _MAINTENANCE_RETRY
                else:
                    _LOG.exception("Usage queue scan failed")
            except Exception:
                _LOG.exception("Usage queue scan failed")
            if self._active():
                self.wake.wait(delay)

    def scan_once(self):
        return scan_due(self.state) if self._active() else None
