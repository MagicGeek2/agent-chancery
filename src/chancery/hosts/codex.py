"""Validate a Codex hook before opening its state root."""

from contextlib import closing

from chancery.common import is_utf8
from chancery.state import state_database_exists
from .codex_wait import uuid

HOOK_SQLITE_WAIT = .3


def hook(root, payload, output):
    from .cli import open_host_state
    from .modeb_codex import hook as observe_hook

    if not isinstance(payload, dict) or any(payload.get(key) is not None for key in ("agent_id", "agent_type")):
        return 0
    thread = uuid(payload.get("session_id"))
    turn_id, event = payload.get("turn_id"), payload.get("hook_event_name")
    if (not thread or not isinstance(turn_id, str) or not 0 < len(turn_id) <= 128 or "\0" in turn_id
            or not is_utf8(turn_id) or event not in ("UserPromptSubmit", "Stop", "Interrupt")
            or event == "Stop" and type(payload.get("stop_hook_active")) is not bool):
        return 0
    if event != "UserPromptSubmit" and not state_database_exists(root):
        return 0
    with closing(open_host_state(root, timeout=HOOK_SQLITE_WAIT)) as state:
        return observe_hook(state, payload, output)
