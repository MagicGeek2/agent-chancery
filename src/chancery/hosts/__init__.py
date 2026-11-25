"""Optional reminders bound to caller and original task evidence."""

import sqlite3

CLAUDE_CEILING_BYTES = 65536
CODEX_CEILING_BYTES = 32768
READ_WRITE_TIMEOUT = .025


def write_busy(exc):
    code = getattr(exc, "sqlite_errorcode", 0) & 0xff
    return code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
