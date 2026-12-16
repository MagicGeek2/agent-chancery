"""Recognize Codex MCP thread identities and original read evidence."""

import json
from uuid import UUID

from . import events


def uuid(value):
    if not isinstance(value, str) or len(value) != 36:
        return None
    try:
        canonical = str(UUID(value))
    except ValueError:
        return None
    return canonical if canonical == value.lower() else None


def thread_id(call):
    return uuid(call.host_meta("threadId")) if call.host_client() == "codex-mcp-client" else None


def _read_parts(body, tool, *, turn_id=None):
    source = body.get("source") if tool == "result" else None
    observation_sections = ("diagnostics", "observation")
    if source == "turns":
        if turn_id is None or turn_id != body.get("turn_id"):
            return
    if source in ("turns", *observation_sections):
        if body.get("offset") != 0 or body.get("eof") is not True:
            return
        try:
            details = json.loads(body.get("text"))
        except (ValueError, TypeError, RecursionError):
            return
        if source == "turns":
            original = events.ref(body)
            if not isinstance(details, list) or not any(
                isinstance(turn, dict) and events.ref(turn) == original
                and turn.get("terminal_kind") == body.get("terminal_kind") for turn in details
            ):
                return
        else:
            if not isinstance(details, dict):
                return
            body = {**body, "observation_end_basis": details.get("observation_end_basis")}
    for part in events.rpc_bodies(body):
        if not part.get("operation_id") or not all(field in part for field in events.REF_FIELDS):
            continue
        if part.get("observation_end_basis") and source in observation_sections:
            # These sections expose the basis itself. Match it to the persisted observation-ended event.
            yield {"prompt_terminal": False, **part}
        elif part.get("prompt_terminal") is True or part.get("observation_end_basis") or source == "answer":
            yield part
