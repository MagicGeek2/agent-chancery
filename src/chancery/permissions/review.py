"""Derive an approval scope only from complete, consistent native evidence."""

import json
import math
from pathlib import Path

from chancery.common import dumps, fingerprint
from .source import no_duplicate_json, source_text

SCOPE_LIMIT = 12000
ALLOW = {"allow_once", "allow_always"}
REJECT = {"reject_once", "reject_always"}
KINDS = ALLOW | REJECT
PENDING_REVIEW = ("native_projection_pending", "permission_review_pending")
METADATA = {"toolCallId", "sessionUpdate", "title", "status", "rawOutput"}
BASH_DISPLAY = "Requesting approval to Running: "


def original_options(params):
    options = params.get("options")
    if (not isinstance(options, list) or not options
            or any(not isinstance(row, dict) or not isinstance(row.get("optionId"), str)
                   or not row["optionId"] or not isinstance(row.get("kind"), str) or row["kind"] not in KINDS
                   for row in options)):
        return None
    return options if len({row["optionId"] for row in options}) == len(options) else None


def _one_text(content):
    if not isinstance(content, list) or len(content) != 1:
        return None
    block = content[0]
    if not isinstance(block, dict) or set(block) != {"type", "content"} or block.get("type") != "content":
        return None
    body = block["content"]
    if not isinstance(body, dict) or set(body) != {"type", "text"} or body.get("type") != "text":
        return None
    return body["text"] if isinstance(body["text"], str) else None


def has_split_bash_preview(message):
    """Recognize the single native display field that may end in a UTF-16 half."""
    if message.get("method") != "session/request_permission":
        return False
    params = message.get("params")
    tool = params.get("toolCall") if isinstance(params, dict) else None
    if not isinstance(tool, dict) or tool.get("title") != "Bash":
        return False
    shown = _one_text(tool.get("content"))
    if not shown or not shown.startswith(BASH_DISPLAY) or not shown.endswith("…") or len(shown) <= len(BASH_DISPLAY)+1:
        return False
    if not 0xD800 <= ord(shown[-2]) <= 0xDBFF:
        return False
    try:
        shown[:-2].encode("utf-8")
        remainder = {**message, "params": {**params, "toolCall": {k: v for k, v in tool.items() if k != "content"}}}
        dumps(remainder).encode("utf-8")
    except UnicodeError:
        return False
    return True


def _fields(tool):
    return {key: value for key, value in tool.items() if key not in METADATA and value is not None}


def _json_object(text):
    try:
        value = no_duplicate_json(text)
        return value if isinstance(value, dict) else None
    except (ValueError, TypeError, RecursionError):
        return None


def _same(left, right):
    return source_text(left) == source_text(right)


def _bash_input(requested, before, workspace):
    tool = requested["toolCall"]
    if set(requested) != {"sessionId", "toolCall", "options"} or set(tool) != {"toolCallId", "title", "content"}:
        return None, "unrecognized_native_permission_display"
    shown = _one_text(tool["content"])
    if shown is None or not shown.startswith(BASH_DISPLAY):
        return None, "native_permission_display_mismatch"
    options = requested["options"]
    if any(set(row) - {"optionId", "kind", "name"} or not isinstance(row.get("name", ""), str)
           for row in options):
        return None, "unrecognized_native_permission_options"

    previous, raw_inputs = "", []
    starts = 0
    for update in before:
        starts += update["sessionUpdate"] == "tool_call"
        if (update.get("title", "Bash") != "Bash" or update.get("kind", "execute") != "execute"
                or set(_fields(update)) - {"content", "rawInput", "locations", "kind"}
                or update.get("locations") or update.get("rawOutput")):
            return None, "native_input_source_ambiguous"
        if update.get("content") is not None:
            current = _one_text(update["content"])
            if current is None or not current.startswith(previous):
                return None, "native_input_stream_ambiguous"
            previous = current
        if update.get("rawInput") is not None:
            raw_inputs.append(update["rawInput"])
    if starts != 1 or not before or before[0]["sessionUpdate"] != "tool_call":
        return None, "native_input_source_ambiguous"
    args = _json_object(previous) if previous else (raw_inputs[-1] if raw_inputs else None)
    if not isinstance(args, dict):
        return None, "native_input_incomplete"
    if any(not _same(value, args) for value in raw_inputs):
        return None, "native_input_representations_conflict"
    scope = _execute_scope(args, workspace)
    if scope is None:
        return None, "invalid_native_bash_arguments"
    command = scope["command"]
    preview = shown[len(BASH_DISPLAY):]
    if preview != command:
        target = command.encode("utf-16-le")
        prefix = preview[:-1].encode("utf-16-le", "surrogatepass")
        if not preview.endswith("…") or not prefix or len(prefix) >= len(target) or not target.startswith(prefix):
            return None, "native_permission_display_mismatch"
    return scope, None


def _execute_scope(args, workspace):
    allowed = {"command", "cwd", "timeout", "description", "run_in_background", "disable_timeout"}
    command = args.get("command")
    cwd = args.get("cwd", workspace)
    timeout = args.get("timeout", 0)
    if (set(args) - allowed or not isinstance(command, str) or not command or "\x00" in command
            or not isinstance(cwd, str) or not cwd or "\x00" in cwd
            or type(timeout) not in (int, float) or isinstance(timeout, float) and not math.isfinite(timeout)
            or not isinstance(args.get("description", ""), str)
            or args.get("run_in_background", False) is not False
            or type(args.get("disable_timeout", False)) is not bool):
        return None
    command.encode("utf-8")
    cwd.encode("utf-8")
    return {"kind": "execute", **args, "cwd": str(Path(workspace) / cwd)}


def _agy_scope(scope, workspace):
    from chancery.native.agy import callback_paths

    args = scope.get("rawInput")
    name = scope.get("name")
    if (not isinstance(name, str) or not name or not isinstance(args, dict) or not args
            or "args" in scope and not _same(scope["args"], args)):
        return None, "native_input_representations_conflict"
    content = scope.get("content", [])
    if not isinstance(content, list) or any(
        not isinstance(part, dict) or part.get("type") != "diff"
        or not isinstance(part.get("path"), str) or not part["path"] for part in content
    ):
        return None, "unrecognized_native_permission_display"
    kind = scope.get("kind")
    command = args.get("CommandLine")
    if kind == "execute":
        if not isinstance(command, str) or not command or "\0" in command or content:
            return None, "invalid_native_command_arguments"
        return {**scope, "command": command, "workspace": workspace}, None
    paths = callback_paths(scope)
    if paths is None:
        return None, "native_path_scope_unavailable"
    if kind == "edit":
        target = args.get("Path")
        if not isinstance(target, str) or not target or "\0" in target:
            return None, "invalid_native_edit_arguments"
        base = Path(workspace)
        try:
            resolved = (base / target).resolve()
            if any((base / path).resolve() != resolved for path in paths):
                return None, "native_input_representations_conflict"
        except (OSError, RuntimeError, ValueError):
            return None, "native_path_scope_unavailable"
        return {**scope, "path": str(base / target), "workspace": workspace}, None
    return scope, None


def _scope(document, workspace, provider=None):
    request = document["request"]
    tool = request["params"]["toolCall"]
    title = tool.get("title")
    before, merged = [], {}
    for event in document["updates"]:
        data = event["data"]
        if (reported_title := data.get("title")) is not None:
            if (not isinstance(reported_title, str) or not reported_title
                    or title is not None and reported_title != title):
                return None, "native_permission_tool_identity_conflict"
            title = reported_title
        fields = _fields(data)
        if event["observed_sequence"] > request["observed_sequence"]:
            if (data["sessionUpdate"] == "tool_call"
                    or any(key not in merged or not _same(merged[key], value) for key, value in fields.items())):
                return None, "scope_changed_after_request"
        else:
            before.append(data)
            merged.update(fields)
    if sum(update["sessionUpdate"] == "tool_call" for update in before) > 1:
        return None, "native_input_source_ambiguous"
    requested = _fields(tool)
    if title == "Bash":
        if "rawInput" not in requested and _json_object(_one_text(tool.get("content"))) is None:
            return _bash_input(request["params"], before, workspace)
    if any(not _same(merged[key], requested[key]) for key in merged.keys() & requested.keys()):
        return None, "request_update_scope_mismatch"
    scope = {**merged, **requested}
    if provider == "agy":
        return _agy_scope(scope, workspace)
    parsed = _json_object(_one_text(scope.get("content")))
    if title == "Bash":
        args = scope.get("rawInput", parsed)
        if not isinstance(args, dict) or (parsed is not None and not _same(args, parsed)):
            return None, "native_input_representations_conflict"
        if set(scope) - {"rawInput", "content", "kind"} or scope.get("kind", "execute") != "execute":
            return None, "unrecognized_native_bash_scope_fields"
        if "content" in scope and parsed is None:
            return None, "native_permission_display_mismatch"
        verified = _execute_scope(args, workspace)
        return (verified, None) if verified is not None else (None, "invalid_native_bash_arguments")
    if title is not None and (not isinstance(title, str) or not title):
        return None, "native_permission_tool_identity_conflict"
    arguments = scope.get("rawInput", parsed)
    if not isinstance(arguments, dict) or not arguments:
        return None, "operation_scope_missing"
    for fields in [*before, requested]:
        if "rawInput" in fields and fields["rawInput"] is not None and not _same(fields["rawInput"], arguments):
            return None, "native_input_representations_conflict"
        if fields.get("content"):
            text = _one_text(fields["content"])
            if text != "":
                encoded = _json_object(text)
                if encoded is None:
                    return None, "unrecognized_native_permission_display"
                if not _same(encoded, arguments):
                    return None, "native_input_representations_conflict"
    if before and not requested.keys() & merged.keys() and requested and merged:
        return None, "request_update_scope_not_comparable"
    return scope, None


def make_review(binding, params, document, snapshot, latest, workspace, *, reason=None, provider=None):
    options = params.get("options")
    scope = None
    if original_options(params) is None:
        reason = "invalid_permission_options"
    elif reason is None and document is not None:
        try:
            scope, reason = _scope(document, workspace, provider)
            body = dumps(scope, sort_keys=True).encode("utf-8") if scope is not None else None
        except (OSError, ValueError, RuntimeError):
            scope, reason = None, "invalid_native_scope"
    if scope is None:
        status, reason = "review_required", reason or "permission_source_unavailable"
    elif len(body) > SCOPE_LIMIT:
        status, reason = "full_read_required", "operation_scope_requires_full_read"
    else:
        status, reason = "ready", None
    result = {"binding": binding, "status": status, "reason": reason, "options": options,
              "scope_sha256": fingerprint(scope) if scope is not None else None,
              "source_snapshot_sha256": snapshot["sha256"] if snapshot is not None else None,
              "snapshot_native_frontier": snapshot["through_seq"] if snapshot is not None else None,
              "latest_native_frontier": latest, "update_count": snapshot["update_count"] if snapshot is not None else None}
    digest = fingerprint(result)
    result["review_sha256"] = digest
    result["respond_args"] = {"task_id": binding["task_id"], "request_id": binding["request_id"], "review_sha256": digest}
    if status == "ready":
        result["scope"] = scope
        result["instruction"] = "确认用户授权后，用 respond_args 和原 option_id 调用 respond。"
    elif status == "full_read_required":
        result["instruction"] = "读完固定原件并确认用户授权后，用 respond_args、原件摘要和原 option_id 调用 respond。"
    else:
        result["instruction"] = "范围待审，可选择仍有效的原生拒绝选项。"
    return result


def awaiting_review(binding, params, reason):
    review = make_review(binding, params, None, None, None, None, reason=reason)
    del review["respond_args"]
    return review
