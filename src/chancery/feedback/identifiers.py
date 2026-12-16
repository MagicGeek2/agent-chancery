"""Configuration evidence shared by review and offline route consumers."""

import json

from chancery.common import dumps
from .issues import safe_identifier


def configuration_identifier(value: object, field: str) -> str | None:
    """Return a safe identifier or a compact two-part model ID, otherwise None."""
    if not isinstance(value, str) or len(value) > 128:
        return None
    if all(safe_identifier(part) for part in value.split("/")):
        return value
    if field == "model":
        try:
            parts = json.loads(value)
        except (ValueError, RecursionError):
            return None
        if isinstance(parts, list) and len(parts) == 2 and all(
            isinstance(name, str) and all(safe_identifier(part) for part in name.split("/")) for name in parts
        ):
            return dumps(parts)
    return None
