"""Retry small state repairs without tying them to a native controller."""

from threading import Condition, Thread

from chancery.state import write_busy


class DeferredWrites:
    def __init__(self, changed, report_failure):
        self._changed = changed
        self._report_failure = report_failure
        self._condition = Condition()
        self._pending = {}
        self._closing = False
        self._worker = Thread(target=self._run, name="chancery-deferred-writes", daemon=True)
        self._worker.start()

    def submit(self, key, write):
        with self._condition:
            if not self._closing:
                self._pending.setdefault(key, write)
                self._condition.notify()

    def close(self, timeout):
        with self._condition:
            self._closing = True
            self._condition.notify_all()
        self._worker.join(timeout)

    def _run(self):
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._pending or self._closing)
                if not self._pending:
                    return
                key = next(iter(self._pending))
                write = self._pending[key]
            retry = False
            try:
                write()
            except Exception as error:
                retry = write_busy(error)
                if not retry or self._closing:
                    self._report_failure(error, key[1])
            with self._condition:
                del self._pending[key]
                if retry and not self._closing:
                    self._pending[key] = write
                    self._condition.wait(timeout=0.05)
            if not retry:
                self._changed()
