"""Verify native caller session identities for watch registrations."""

from dataclasses import dataclass
import re


_SESSION_VARIABLE = {
    "kimi": "KIMI_CODE_SESSION_ID", "dsh": "DSH_SESSION_ID", "agy": "ANTIGRAVITY_CONVERSATION_ID",
}
_SESSION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}\Z")


@dataclass(frozen=True)
class WatchIdentity:
    host: str
    session_id: str | None

    @property
    def binding_level(self):
        if self.session_id is not None:
            return "session"
        return "pending" if self.host == "agy" else "ticket_only"

    def proof(self):
        return {"host": self.host, "host_session": self.session_id}


def collect_identity(host, environ):
    session = environ.get(_SESSION_VARIABLE[host], "")
    return WatchIdentity(host, session if isinstance(session, str) and _SESSION_ID.fullmatch(session) else None)
