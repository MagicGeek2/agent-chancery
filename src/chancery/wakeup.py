"""A level-triggered stop signal for threads blocked on Unix descriptors."""

import os
from contextlib import suppress
from threading import Lock


class WakePipe:
    def __init__(self):
        self._lock = Lock()
        self._closed = False
        self.reader, self._writer = os.pipe()
        try:
            os.set_blocking(self._writer, False)
        except BaseException:
            self.close()
            raise

    def dup_reader(self):
        with self._lock:
            if self._closed:
                raise OSError("Wake pipe is closed")
            return os.dup(self.reader)

    def wake(self):
        # Leave the byte readable until every poller has stopped.
        with self._lock:
            if not self._closed:
                with suppress(BlockingIOError):
                    os.write(self._writer, b"\0")

    def close(self):
        with self._lock:
            if not self._closed:
                self._closed = True
                try:
                    os.close(self.reader)
                finally:
                    os.close(self._writer)
