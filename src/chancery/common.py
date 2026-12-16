"""Small shared types for the tool boundary and persisted evidence."""

from base64 import urlsafe_b64decode, urlsafe_b64encode
from datetime import UTC, datetime, timedelta
import hashlib
import json


class ToolError(Exception):
    def __init__(self, code, message, *, may_have_sent=False, **details):
        super().__init__(message)
        self.code = code
        self.details = details
        self.may_have_sent = may_have_sent

    def body(self):
        return {
            **self.details,
            "code": self.code,
            "message": str(self),
            "this_call_may_have_sent": self.may_have_sent,
        }


def utc_now():
    return datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def utc_microseconds(instant):
    """Compare an aware datetime with persisted microseconds without a float round trip."""
    return (instant - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)


def dumps(value, *, sort_keys=False):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=sort_keys,
                      allow_nan=False)


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def fingerprint(value):
    return digest(dumps(value, sort_keys=True))


def rpc_id(value):
    return type(value) in (int, str)


def is_utf8(text):
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def encode_cursor(payload):
    return urlsafe_b64encode(dumps(payload).encode()).decode().rstrip("=")


def decode_cursor(value):
    return json.loads(urlsafe_b64decode(value + "=" * (-len(value) % 4)))


def diagnostic_write_facts(diagnostic):
    status = diagnostic.get("write_status")
    if status not in ("not_started", "not_written", "written", "unknown"):
        return {}
    scope = diagnostic.get("write_status_scope")
    if scope is None:
        method = diagnostic.get("method")
        if method in ("thread/start", "thread/read", "thread/resume"):
            # Old schema-drift events carried the exception default even for
            # received replies. Keep it in the log and show the proved write.
            if diagnostic.get("code") == "native_payload_unrecognized":
                status = "written"
            scope = "native_rpc"
        elif method == "thread/turns/list":
            # Old turn-history diagnostics could carry the pending prompt receipt.
            scope = "business_action"
    if scope == "business_action" or (scope == "native_rpc" and isinstance(diagnostic.get("method"), str)):
        return {"write_status": status, "write_status_scope": scope}
    return {}
