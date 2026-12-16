"""Optional reminders bound to caller and original task evidence."""

import sqlite3
from time import monotonic, sleep

from chancery.state import StateBusy, write_busy

CLAUDE_CEILING_BYTES = 65536
CODEX_CEILING_BYTES = 32768
KIMI_BASH_TIMEOUT = 600
READ_WRITE_TIMEOUT = .025


def retry_busy(action, deadline, *, pause=.05):
    from chancery.state.modeb_store import ModeBError

    while True:
        try:
            return action()
        except (sqlite3.OperationalError, StateBusy, ModeBError) as exc:
            remaining = deadline - monotonic()
            busy = (isinstance(exc, StateBusy) or write_busy(exc)
                    or isinstance(exc, ModeBError) and exc.code == "busy")
            if not busy or remaining <= 0:
                raise
            sleep(min(pause, remaining))
