"""Identify agy errors with a known ACP wire signature."""

import re
from collections.abc import Sequence
from pathlib import Path


PERMISSION_MODES = {"native": "default", "auto-approve": "accept-edits", "skip": None}

_UNSUPPORTED_MODEL = re.compile(
    r'\n⚠ agent executor error: generating and executing: Error 404, '
    r'Message: Model "[^"\r\n]+" is not supported by any configured account '
    r'in this group, Status: NOT_FOUND, Details: \[\]\n'
)


def is_authentication_required(error: dict) -> bool:
    """Check the explicit agy authentication rejection from session setup."""
    code = error.get("code")
    return type(code) is int and code == -32000 and error.get("message") == "Authentication required"


def is_unsupported_model_response(chunks: Sequence[str], result: dict) -> bool:
    """Check the recorded shape using only visible chunks and the matching prompt result."""
    if result.get("stopReason") != "end_turn" or "usage" in result or len(chunks) != 1:
        return False
    # agy sends this error as a complete chunk in 1.5.18. A substring match
    # would also accept normal answers that quote or discuss the error.
    return _UNSUPPORTED_MODEL.fullmatch(chunks[0]) is not None


def combination_family(models: dict, families: Sequence[dict], model_id: str) -> tuple[str, str] | None:
    """Relate a listed combination to a family and the displayed effort name."""
    entries = models.get("availableModels")
    if not isinstance(entries, list):
        return None
    matches = [entry.get("name") for entry in entries
               if isinstance(entry, dict) and entry.get("modelId") == model_id]
    if len(matches) != 1 or not isinstance(matches[0], str):
        return None
    name = matches[0]
    if not name.endswith(")"):
        return None
    family_name, separator, effort_name = name[:-1].rpartition(" (")
    if not separator or not effort_name:
        return None
    family_ids = [item["value"] for item in families if item.get("name") == family_name]
    return (family_ids[0], effort_name) if len(family_ids) == 1 else None


def callback_paths(tool: dict) -> tuple[str, ...]:
    """Return explicit structured paths. CommandLine is opaque."""
    raw_input = tool.get("rawInput")
    paths = []
    if isinstance(raw_input, dict):
        paths.append(raw_input.get("Path"))
    content = tool.get("content")
    if isinstance(content, list):
        paths.extend(part.get("path") for part in content
                     if isinstance(part, dict) and part.get("type") == "diff")
    locations = tool.get("locations")
    if isinstance(locations, list):
        paths.extend(item.get("path") for item in locations if isinstance(item, dict))
    return tuple(path for path in paths if isinstance(path, str) and path and "\0" not in path)


def automatic_callback_policy(params: dict, workspace: str) -> tuple[str, str]:
    tool = params.get("toolCall")
    if not isinstance(tool, dict):
        return "reject", "native_tool_scope_unavailable"
    paths = callback_paths(tool)
    if paths:
        try:
            directory = Path(workspace).resolve()
            inside = all((directory / path).resolve().is_relative_to(directory) for path in paths)
        except (OSError, ValueError, RuntimeError):
            return "reject", "native_path_scope_unavailable"
        return ("auto-approve", "workspace_path") if inside else ("reject", "outside_workspace")
    return "auto-approve", "native_path_scope_unverified"
