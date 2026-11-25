"""Small shared types for the tool boundary and persisted evidence."""

from base64 import urlsafe_b64decode, urlsafe_b64encode
from datetime import UTC, datetime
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
