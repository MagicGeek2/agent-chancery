"""Optional reminders bound to caller and original task evidence."""

import sqlite3
from time import monotonic, sleep

from chancery.state import write_busy

CLAUDE_CEILING_BYTES = 65536
CODEX_CEILING_BYTES = 32768
KIMI_BASH_TIMEOUT = 600
READ_WRITE_TIMEOUT = .025


def retry_busy(action, deadline, *, pause=.05):
    while True:
        try:
            return action()
        except sqlite3.OperationalError as exc:
            remaining = deadline - monotonic()
            if not write_busy(exc) or remaining <= 0:
                raise
            sleep(min(pause, remaining))
