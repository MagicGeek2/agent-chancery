"""Validate private Codex Stop and Interrupt evidence in runtime and archives."""

import re

from chancery.common import is_utf8

from . import StateError
from .modeb_schema import _uuid, load_json


DIRECTORY = "pending-host"
_FILE = re.compile(r"(writing-)?([0-9a-f]{32})\.json")
_MAX_BYTES = 8192


def pending_name(name):
    return _FILE.fullmatch(name)


def read_boundary(stream, name, generation):
    match = pending_name(name)
    if match is None:
        raise StateError("Invalid pending host witness filename")
    try:
        value = load_json(stream.read(_MAX_BYTES + 1).decode("utf-8"), limit=_MAX_BYTES)
    except (ValueError, RecursionError) as exc:
        if match[1]:
            return None  # An incomplete draft was never published.
        raise StateError("Invalid pending host witness JSON") from exc
    if (not isinstance(value, dict) or type(value.get("v")) is not int or value["v"] != 1
            or value.get("nonce") != match[2] or value.get("root_id") != generation.root_id
            or type(value.get("install_epoch")) is not int or not 0 < value["install_epoch"] <= generation.install_epoch
            or not _uuid(value.get("thread")) or not isinstance(value.get("context"), str)
            or re.fullmatch(r"[0-9a-f]{64}", value["context"]) is None
            or type(value.get("seq")) is not int or not 0 < value["seq"] < 2**63
            or not isinstance(turn := value.get("turn_id"), str) or not 0 < len(turn) <= 128 or "\0" in turn
            or not is_utf8(turn)
            or (value.get("event") != "Interrupt" and
                (value.get("event") != "Stop" or type(value.get("stop_hook_active")) is not bool))):
        if match[1]:
            return None
        raise StateError("Invalid pending host witness scope")
    return value
