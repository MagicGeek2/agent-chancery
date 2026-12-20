"""Identify agy errors with a known ACP wire signature."""

import re
from collections.abc import Sequence
from pathlib import Path


PERMISSION_MODES = {"native": "default", "auto-approve": "accept-edits", "skip": None}

ENDPOINT_WARNING_LIMIT = 4096
_EXECUTOR_404 = (
    r"⚠\ufe0f?\s*agent executor error\s*:\s*(?:generating and executing\s*:\s*)?"
    r"(?:HTTP(?:\s+(?:error|status(?:\s+code)?))?|error)\s*:?\s*404\b"
)
_MODEL_REJECTION = (
    r"""model\s+(?:"[^"\r\n]{1,256}"|'[^'\r\n]{1,256}'|[\w./:-]{1,256})"""
    r"\s+(?:is\s+)?not\s+(?:supported|available)\s+(?:by|for)\s+"
    r"(?:any|the)\s+configured\s+accounts?(?:\s+in\s+(?:this|the)\s+group)?"
)
_NOT_FOUND = r"NOT[_ -]FOUND"
_UNSUPPORTED_MODEL = re.compile(
    _EXECUTOR_404 + r"[\s,:;.-]+(?:message\s*:\s*)?" + _MODEL_REJECTION
    + r"[\s,:;.-]+(?:status\s*:\s*)?" + _NOT_FOUND
    + r"(?:[\s,:;.-]+details\s*:\s*(?:\[[^\[\]\r\n]{0,512}\]|\{[^{}\r\n]{0,512}\}))?\.?",
    re.IGNORECASE,
)
_EXECUTOR_WARNING = re.compile(_EXECUTOR_404, re.IGNORECASE)
_REJECTION_MESSAGE = re.compile(_MODEL_REJECTION + r"\.?", re.IGNORECASE)
_ENDPOINT_STATUS = re.compile(_NOT_FOUND, re.IGNORECASE)
_USAGE_LIMIT = re.compile(
    r"⚠\ufe0f?\s*(?:(?:\d+-hour|7-day|daily|weekly)\s+)?(?:third-party\s+)?"
    r"(?:usage|quota|rate)(?:\s+limit)?\s+reached\b.*", re.IGNORECASE,
)
_RESET = re.compile(r"\bresets\s+in\s+((?:\d+[dhms])+)\b", re.IGNORECASE)


def reset_duration(value) -> str | None:
    if isinstance(value, str) and len(value) <= 32 and re.fullmatch(r"(?:[0-9]+[dhms])+", value, re.I | re.ASCII):
        return value
    return None


def usage_limit_warning(chunks: Sequence[str], result: dict) -> dict | None:
    """Recognize only an AGY terminal line, including after partial output."""
    if result.get("stopReason") != "end_turn":
        return None
    prefix, _, line = "".join(chunks).rstrip().rpartition("\n")
    if not _USAGE_LIMIT.fullmatch(line.strip()) or line.startswith(("    ", "\t")):
        return None
    fence = None
    for marker in re.finditer(r"^ {0,3}(\x60{3,}|~{3,})([^\n]*)", prefix, re.MULTILINE):
        token = marker[1]
        if fence is None:
            fence = token
        elif token.startswith(fence) and not marker[2].strip():
            fence = None
    if fence:
        return None
    reset = _RESET.search(line)
    duration = reset_duration(reset[1]) if reset else None
    return {"reason": "agy_usage_limit_reached", **({"resets_in": duration} if duration else {})}


def is_authentication_required(error: dict) -> bool:
    """Check the explicit agy authentication rejection from session setup."""
    code = error.get("code")
    return type(code) is int and code == -32000 and error.get("message") == "Authentication required"


def supports_session_method(capabilities: dict, method: str) -> bool:
    for key in ("sessionCapabilities", "session_capabilities"):
        session = capabilities.get(key)
        if isinstance(session, dict) and isinstance(session.get(method), dict):
            return True
    return method == "load" and any(capabilities.get(key) is True for key in ("loadSession", "load_session"))


def endpoint_warning(chunks: Sequence[str], result: dict) -> str | None:
    """Classify unverified warning text carried by agent message chunks."""
    if result.get("stopReason") != "end_turn" or result.get("usage") is not None:
        return None
    if sum(map(len, chunks)) > ENDPOINT_WARNING_LIMIT:
        return None
    text = "".join(chunks).strip()
    if _UNSUPPORTED_MODEL.fullmatch(text):
        return "matched"
    return "ambiguous" if _EXECUTOR_WARNING.match(text) else None


def is_unsupported_model_error(error: dict) -> bool:
    """Recognize endpoint rejection in an already bound JSON-RPC error."""
    data = error.get("data")
    fields = (error, data) if isinstance(data, dict) else (error,)
    endpoint = any(
        type(value) is int and value == 404 or isinstance(value, str) and bool(_ENDPOINT_STATUS.fullmatch(value))
        for part in fields for key in ("code", "status", "statusCode", "httpStatus") if (value := part.get(key)) is not None
    )
    return endpoint and any(
        isinstance(message, str) and len(message) <= ENDPOINT_WARNING_LIMIT
        and (_REJECTION_MESSAGE.fullmatch(message.strip()) or _UNSUPPORTED_MODEL.fullmatch(message.strip()))
        for part in fields if (message := part.get("message")) is not None
    )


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


def combination_settings(models, families, efforts, current_model, identifier):
    """Match a listed ACP ID to unique native config option values."""
    entries = models.get("availableModels")
    if not isinstance(entries, list) or sum(
        isinstance(entry, dict) and entry.get("modelId") == identifier for entry in entries
    ) != 1:
        return None
    family_ids = [item["value"] for item in families]
    # An ID that already names a family does not fix a thought level.
    if identifier in family_ids:
        return None
    effort_ids = [item["value"] for item in efforts]
    matches = [(family, effort) for family in family_ids for effort in effort_ids
               if identifier == f"{family}-{effort}"]
    if len(matches) == 1:
        return matches[0]
    if matches or any(identifier.startswith(f"{family}-") for family in family_ids):
        return None
    # Older opaque IDs can be matched against the active family's menu when
    # both native option names are unique.
    named = combination_family(models, families, identifier)
    if named is not None and named[0] == current_model and family_ids.count(current_model) == 1:
        values = [item["value"] for item in efforts if item.get("name") == named[1]]
        if len(values) == 1 and effort_ids.count(values[0]) == 1:
            return current_model, values[0]
    return None


def callback_paths(tool: dict) -> tuple[str, ...] | None:
    """Return explicit structured paths. CommandLine is opaque."""
    raw_input = tool.get("rawInput")
    paths = []
    if isinstance(raw_input, dict) and "Path" in raw_input:
        paths.append(raw_input["Path"])
    content = tool.get("content")
    if isinstance(content, list):
        paths.extend(part.get("path") for part in content
                     if isinstance(part, dict) and part.get("type") == "diff")
    locations = tool.get("locations")
    if locations is not None:
        if not isinstance(locations, list) or any(not isinstance(item, dict) for item in locations):
            return None
        paths.extend(item.get("path") for item in locations)
    if any(not isinstance(path, str) or not path or "\0" in path for path in paths):
        return None
    return tuple(paths)


def automatic_callback_policy(params: dict, workspace: str) -> tuple[str, str]:
    tool = params.get("toolCall")
    if not isinstance(tool, dict):
        return "reject", "native_tool_scope_unavailable"
    paths = callback_paths(tool)
    if paths is None:
        return "reject", "native_path_scope_unavailable"
    if paths:
        try:
            directory = Path(workspace).resolve()
            inside = all((directory / path).resolve().is_relative_to(directory) for path in paths)
        except (OSError, ValueError, RuntimeError):
            return "reject", "native_path_scope_unavailable"
        return ("auto-approve", "workspace_path") if inside else ("reject", "outside_workspace")
    return "auto-approve", "native_path_scope_unverified"
