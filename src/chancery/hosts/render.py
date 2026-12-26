"""Prepare user and executor text for quoted reminder fields."""

from html import escape
import math
import re
import shlex
from unicodedata import category

from chancery.common import diagnostic_write_facts, dumps
from chancery.native.agy import reset_duration
from chancery.guide import (
    CONFIGURATION_EVIDENCE_REQUIREMENTS, CONFIGURATION_FIELD_PATH, configuration_result_args,
)

from . import KIMI_BASH_TIMEOUT, events


INTERACTION_KINDS = {"question", "permission"}
REQUEST_READ_HINT = "当前请求仍待核对，请按 read 回读原操作。"
REQUEST_REPLY_HINT = "按 request_read 读原件到 eof，核对授权后答复。"
DIAGNOSTICS_READ_HINT = '用 result(section="diagnostics") 按原 turn_id 查原因。'
# These wire names keep the shared renderer independent of native Codex startup.
_REPLY_FIELDS = {
    "item/commandExecution/requestApproval": "提交原件中的 option_id",
    "item/fileChange/requestApproval": "提交原件允许的 action，接受时用 content={}",
    "item/permissions/requestApproval": "提交原件允许的 action，接受时按原权限范围填写 content.permissions",
    "item/tool/requestUserInput": "按原问题填写 content.answers",
    "mcpServer/elicitation/request": "提交原件允许的 action，接受时按表单填写 content",
    "elicitation/create": "提交原件允许的 action，接受时按表单填写 content",
    "session/request_permission": "提交原件中的 option_id",
}


def interaction_hint(request):
    verify = ("先核对原问题和允许的答复。" if request["kind"] == "question"
              else "先核对原权限请求、审阅原件和允许的答复。")
    if request.get("request_read"):
        verify = "按 request_read 读到 eof。" + verify
    fields = _REPLY_FIELDS.get(request.get("method"), "按原件所列方式答复")
    return f"{verify}核对用户授权后，用 respond {fields}。处理后再继续等。"


def completion_fields(ref, *, compact=False):
    hint = "用 result 按原 turn_id 读取正文和归属。"
    arguments = configuration_result_args(ref)
    if arguments is None:
        return {"hint": hint}
    hint += '仅在排查异常或审计实际模型与强度时，核对同轮证据，必要时按原轮读 result(section="configuration")。'
    if compact:
        hint += f"实际配置看 {CONFIGURATION_FIELD_PATH}，缺证报 unknown 和原因。"
        return {"hint": hint}
    return {"hint": hint + CONFIGURATION_EVIDENCE_REQUIREMENTS,
            "configuration_read": {"tool": "result", "arguments": arguments}}


def terminal_diagnostic(basis):
    digest = basis.get("sha256")
    if (basis.get("source"), basis.get("event"), basis.get("native_state")) == (
        "acp", "session/prompt", "native_rpc_error",
    ) and isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest):
        return {"code": "native_prompt_response", "method": "session/prompt", "source_sha256": digest}
    return None


_CREDENTIAL = re.compile(
    r"authorization\s*[:=]|\bbearer\s+\S+|"
    r"(?:api[-_ ]?key|access[-_ ]?key|secret|password|passwd|token)\s*[:=]|"
    r"(?:credential|secret|password|token|api[-_]?key)[_-][A-Za-z0-9_-]+|"
    r"\b(?:sk-[A-Za-z0-9_-]{8,}|gh[pousr]_[A-Za-z0-9_]+|eyJ[A-Za-z0-9_-]+\.)|"
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----",
    re.IGNORECASE,
)
_PROGRAM = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.+-]{0,119}\Z")


def _program_name(command):
    if not isinstance(command, str):
        return None
    try:
        lexer = shlex.shlex(command, posix=True, punctuation_chars=True)
        lexer.whitespace_split = True
        first = next(lexer, "")
    except ValueError:
        return None
    name = first.rsplit("/", 1)[-1]
    if _PROGRAM.fullmatch(name) and not _CREDENTIAL.search(name):
        return name
    return None


def untrusted_excerpt(value, *, limit):
    """Return a bounded string for a quoted field, with markup and controls escaped."""
    if not isinstance(value, str) or not value:
        return ""
    if _CREDENTIAL.search(value):
        return "[已省略可能的凭据]"
    chars = []
    for char in value[:limit]:
        if char.isspace():
            chars.append(" ")
        elif category(char) in {"Cc", "Cf", "Cs"}:
            chars.append(f"\\u{{{ord(char):04x}}}")
        else:
            chars.append(char)
    excerpt = escape("".join(chars), quote=False).strip()
    return excerpt + ("…" if len(value) > limit else "")


_CODE = re.compile(r"[A-Za-z][A-Za-z0-9_./-]{0,80}\Z")
_TOOL_STATES = frozenset({
    "pending", "in_progress", "inProgress", "completed", "failed", "declined", "cancelled",
})
_PLAN_STATES = frozenset({"pending", "in_progress", "inProgress", "completed", "failed"})
_COMMAND_TYPES = frozenset({"commandExecution", "execute", "shell", "bash"})
_COUNT_FIELDS = ("tool_calls", "changed_file_count", "running_seconds", "waiting_start_seconds")
_METRIC_FIELDS = (
    "input_tokens", "cached_input_tokens", "cache_read_tokens", "cache_write_tokens",
    "output_tokens", "reasoning_output_tokens", "total_tokens",
    "inputTokens", "cachedInputTokens", "outputTokens", "reasoningOutputTokens", "totalTokens",
    "context_used", "context_limit", "tokens", "size", "used",
)


def _code(value):
    if isinstance(value, str) and _CODE.fullmatch(value) and not _CREDENTIAL.search(value):
        return value
    return None


def _number(value):
    if type(value) is int:
        return 0 <= value < 2**63
    return type(value) is float and math.isfinite(value) and value >= 0


def _metrics(value):
    if not isinstance(value, dict):
        return {}
    out = {key: value[key] for key in _METRIC_FIELDS if _number(value.get(key))}
    if type(value.get("provisional")) is bool:
        out["provisional"] = value["provisional"]
    return out


def _tool_view(value):
    if not isinstance(value, dict):
        return None
    kind = _code(value.get("type") or value.get("kind"))
    status = value.get("status")
    if kind is None or not isinstance(status, str) or status not in _TOOL_STATES:
        return None
    item = {"type": kind, "status": status}
    if kind in _COMMAND_TYPES:
        if name := _program_name(value.get("command")):
            item["command"] = name
    elif title := untrusted_excerpt(value.get("title"), limit=100):
        item["title"] = title
    return item


def _plan_step(value):
    if not isinstance(value, dict):
        return None
    status = value.get("status")
    step = untrusted_excerpt(value.get("step") or value.get("content"), limit=140)
    if isinstance(status, str) and status in _PLAN_STATES and step:
        return {"step": step, "status": status}
    return None


def progress_summary(value):
    """Select the original operation's public progress fields for reads and reminders."""
    if not isinstance(value, dict):
        return {}
    summary = {key: value[key] for key in _COUNT_FIELDS if _number(value.get(key))}
    activity = value.get("activity")
    if isinstance(activity, dict) and activity.get("phase") in ("model", "tool", "other"):
        summary["activity"] = {"phase": activity["phase"]}
    tool = value.get("last_tool")
    if isinstance(tool, dict) and isinstance(tool.get("state"), str) and tool["state"] in _TOOL_STATES:
        summary["last_tool"] = {"state": tool["state"], "title": untrusted_excerpt(tool.get("title"), limit=100)}
    stamp = value.get("last_activity_at")
    if isinstance(stamp, str) and re.fullmatch(r"[0-9TZ:+.\-]{4,40}", stamp):
        summary["last_activity_at"] = stamp
    if commentary := untrusted_excerpt(value.get("latest_commentary"), limit=300):
        summary["latest_commentary"] = commentary
    for field, convert, limit in (("recent_tools", _tool_view, 5), ("plan", _plan_step, 10)):
        parts = value.get(field)
        if isinstance(parts, list):
            if clean := [item for part in parts[:limit] if (item := convert(part)) is not None]:
                summary[field] = clean
    for field in ("tokens", "context"):
        if metrics := _metrics(value.get(field)):
            summary[field] = metrics
    stage = value.get("stage")
    context_usage = value.get("context_usage")
    if context_usage is None and isinstance(stage, dict):
        context_usage = stage.get("context_usage")
    if metrics := _metrics(context_usage):
        summary["context_usage"] = metrics
    return summary


def diagnostic_summary(*values):
    """Group diagnoses and omit native messages, keeping the code for original reads."""
    grouped = {}
    for value in values:
        if not isinstance(value, dict):
            continue
        code = _code(value.get("code") or value.get("origin"))
        if code is None:
            continue
        method = _code(value.get("method"))
        if code in {"protocol_drift", "unknown_optional_fields", "native_payload_unrecognized",
                    "native_turn_settings_read_failed"} and value.get("affects_execution") is False:
            severity = "info"
        elif code in {"progress_unavailable", "stale_activity", "native_usage_invalid"}:
            severity = "warning"
        else:
            severity = "error"
        write = diagnostic_write_facts(value)
        if write.get("write_status_scope") == "native_rpc" and method is None:
            write = {}
        key = severity, code, method, write.get("write_status_scope"), write.get("write_status")
        if key not in grouped:
            grouped[key] = {"severity": severity, "code": code, "count": 0, **write}
            if method is not None:
                grouped[key]["method"] = method
            if code in {"native_payload_unrecognized", "native_turn_settings_read_failed"} and type(value.get("affects_execution")) is bool:
                grouped[key]["affects_execution"] = value["affects_execution"]
        item = grouped[key]
        count = value.get("count")
        item["count"] += count if type(count) is int and 0 < count < 2**63 else 1
    return list(grouped.values())


def outcome_diagnostic_summary(diagnostic, *outcomes):
    progress = (item for outcome in outcomes if isinstance(items := outcome.get("progress_diagnostics"), list)
                for item in items)
    return diagnostic_summary(diagnostic, *progress)


def wait_entry(ref):
    task = {"task_id": ref["task_id"], "operation_id": ref["operation_id"]}
    if ref.get("turn_id") is not None:
        task["turn_id"] = ref["turn_id"]
    return {"tool": "wait", "arguments": {"tasks": [task], "seconds": 0}}


_DSH_WATCH_PREFIX = (
    "# Chancery event watcher, with a read-only subscription for this conversation. "
    "A completed watch produces a reminder with its exact original operation reference."
)
WATCH_REHANG = "需要继续等时，在原会话按原回执重挂同一条后台 watch，或用 wait 回读原操作。"


def pending_watch_receipt(ref, *, host, command, state_dir, ticket, events, state="pending_binding"):
    """Describe a watch that the originating host still needs to start."""
    argv = [str(command), "hook", "watch", "--state-dir", str(state_dir), "--ticket", ticket]
    arguments = {"command": shlex.join(argv), "description": "Chancery event watcher", "run_in_background": True}
    if host == "kimi":
        tool = "Bash"
        arguments["timeout"] = KIMI_BASH_TIMEOUT
    elif host == "dsh":
        tool = "bash"
        # DSH copies a prefix of the command into its native job notification.
        arguments["command"] = _DSH_WATCH_PREFIX + "\nexec " + arguments["command"]
    else:
        raise ValueError("unsupported native watch host")
    return {
        "mode": "event_wake", "host": host, "state": state, "bound": state == "active",
        "can_end_turn": False, "ticket": ticket, "events": list(events), "read": wait_entry(ref),
        "host_action": {"tool": tool, "arguments": arguments},
        "hint": "请用调用方的原生 Bash 启动这条后台命令。后台任务启动后即可结束本轮。 " + WATCH_REHANG,
    }


def scheduled_check_reply(body, *, operation_running, subscription_state, interval_seconds):
    """Tell the caller whether to create another native one-shot check."""
    eligible = (operation_running and subscription_state == "active"
                and type(interval_seconds) is int and interval_seconds > 0)
    schedule = {"allow_reschedule": eligible}
    if eligible:
        schedule["interval_seconds"] = interval_seconds
    return {**body, "scheduled_check": schedule}


def notification_entry(notification_id):
    return {"tool": "wait", "arguments": {"notification_id": notification_id, "seconds": 0}}


def request_read_entry(task_id, request_id):
    return {"tool": "result", "arguments": {"task_id": task_id, "request_id": request_id, "offset": 0}}


def _request_read(item):
    request_id = item.get("request_id")
    if (item["event"] == "needs_interaction" and item.get("kind") != "diagnostic"
            and isinstance(request_id, str) and request_id.strip() and item.get("task_id") and item.get("turn_id")
            and not item.get("recovery") and not item.get("prompt_terminal")
            and item.get("reason") not in {"interaction_conflict", "original_revision_superseded"}):
        return request_read_entry(item["task_id"], request_id)


def diagnostics_read_entry(item):
    failures = {"failed", "interrupted", "cancelled", "canceled", "native_rpc_error"}
    if (item.get("task_id") and item.get("turn_id")
            and (item.get("event") in {"failed", "start_failed", "start_unconfirmed", "observation_ended"}
                 or item.get("state") in failures or item.get("terminal_kind") in failures
                 or item.get("observation_end_basis"))):
        return {"tool": "result", "arguments": {"task_id": item["task_id"], "turn_id": item["turn_id"],
                                                 "section": "diagnostics"}}


def interaction_fields(item, *, include_request=True):
    kind = item.get("kind")
    if kind == "diagnostic":
        return {"kind": kind}
    if item["event"] != "needs_interaction":
        return {}
    fields = {"kind": kind} if kind in INTERACTION_KINDS else {}
    if include_request and (request := item.get("request_id")):
        fields["request_id"] = request
        if type(item.get("generation")) is int:
            fields["generation"] = item["generation"]
    return fields


def action_hint(item):
    event = item["event"]
    if item.get("answer_pending") is True:
        return "原生轮已结束，正文归属仍待核验。用 read 回读原轮。"
    if event == "needs_interaction" and item.get("reason") in {"interaction_conflict", "original_revision_superseded"}:
        return "请用 wait 回读原操作，核对当前请求。"
    if _request_read(item):
        hint = item.get("hint")
        return "先按 request_read 读原件到 eof。" + hint if hint and hint != REQUEST_READ_HINT else REQUEST_REPLY_HINT
    if event == "needs_interaction" and item.get("kind") in INTERACTION_KINDS and not item.get("recovery"):
        return item.get("hint") or REQUEST_READ_HINT
    if event == "stuck" and item.get("quiet_phase") == "waiting_start":
        status = item.get("write_status")
        if status in {"not_started", "not_written"}:
            return "已受理，尚未写出原输入。先用 wait 查证。原操作仍是当前操作时，可用 cancel 停止。"
        if status == "unknown":
            return "原输入的写出结果未知。用 wait 查原操作，或用原请求键核对回执。"
        return "原输入已写出，开工待证。用 wait 查原操作的 native_start_evidence。"
    if event in {"observation_ended", "start_unconfirmed"}:
        hint = "用 wait 核对原操作的观察结束依据和写出状态。写出未知时沿原请求键查证。"
        return joined_hint(DIAGNOSTICS_READ_HINT if diagnostics_read_entry(item) else None, hint)
    if diagnostics_read_entry(item):
        return DIAGNOSTICS_READ_HINT
    diagnostics = item.get("diagnostic_summary") or diagnostic_summary(item.get("diagnostic"))
    if any(entry["code"] == "native_turn_unsettled" for entry in diagnostics):
        return "用 wait 查看原操作缺少的 Codex 线程空闲证据和续聊办法。"


def short_action_hint(item):
    if item["event"] == "needs_interaction" and item.get("kind") != "diagnostic":
        scope = {"question": "原问题", "permission": "原权限"}.get(item.get("kind"), "原请求")
        return f"按 read 核对{scope}。"
    return action_hint(item)


def json_line(body):
    return (dumps(body) + "\n").encode("utf-8")


def frame_with_configuration(body, item, ceiling, *, encode=json_line, continuation=None):
    if request_read := _request_read(item):
        body = {**body, "request_read": request_read}
    elif diagnostics_read := diagnostics_read_entry(item):
        body = {**body, "diagnostics_read": diagnostics_read}
    if (configuration := item.get("turn_configuration")) is not None:
        frame = encode({**body, "turn_configuration": configuration})
        if ceiling is None or len(frame) <= ceiling:
            return frame
        body = {**body, "details_truncated": True}
    frame = encode(body)
    if ceiling is not None and len(frame) > ceiling and "configuration_read" in body:
        compact = {key: value for key, value in body.items() if key != "configuration_read"}
        compact.update(completion_fields(item, compact=True), details_truncated=True)
        compact["hint"] = joined_hint(compact["hint"], continuation)
        return encode(compact)
    return frame


def fit_diagnostics(body, diagnostics, fits):
    """Keep safe summaries in priority order once references and actions fit."""
    if not diagnostics:
        return body
    complete = {**body, "diagnostics": diagnostics}
    if fits(complete):
        return complete
    order = {"error": 0, "warning": 1, "info": 2}
    visible = []
    for row in sorted(diagnostics, key=lambda row: order.get(row["severity"], 3)):
        if fits({**body, "diagnostics": [*visible, row]}):
            visible.append(row)
    return {**body, "diagnostics": visible} if visible else body


def fit_fields(body, fields, fits):
    candidate = {**body, **fields}
    return candidate if fits(candidate) else body


def joined_hint(hint, continuation):
    return " ".join(part for part in (hint, continuation) if part)


def fit_hint(body, full, short, fits, *, continuation=None):
    """Spend only the bytes left after the original reference and read entry."""
    brief = short or full
    choices = (joined_hint(brief, continuation), brief) if continuation else (full, short)
    for hint in choices:
        if hint and fits(candidate := {**body, "hint": hint}):
            return candidate
    return body


class NotificationBudgetError(ValueError):
    code = "notification_frame_budget"

    def __init__(self):
        super().__init__("The original notification reference exceeds the host byte budget.")


def terminal_fields(item):
    """The original terminal and write facts must fit before optional content."""
    event = item["event"]
    terminal = item.get("prompt_terminal")
    observation_ended = event in {"observation_ended", "start_unconfirmed", "start_failed"}
    if type(terminal) is not bool:
        terminal = event in {"completed", "failed"}
    facts = {"prompt_terminal": terminal, "final": terminal and item.get("final") is True}
    if terminal:
        if not facts["final"]:
            attribution = item.get("answer_attribution") or {}
            business = item.get("business_outcome") or {}
            diagnostic = item.get("diagnostic") or {}
            terminal_reason = (diagnostic.get("code") if event == "failed" else
                               business.get("reason") if isinstance(business, dict) else None)
            facts["final_reason"] = (_code(item.get("final_reason")) or _code(terminal_reason)
                                     or _code(attribution.get("reason"))
                                     or "native_final_answer_unverified")
            if item.get("answer_pending") is True:
                facts["answer_pending"] = True
            if duration := reset_duration(item.get("resets_in")):
                facts["resets_in"] = duration
    elif observation_ended:
        facts["write_status"] = _code(item.get("write_status")) or "unknown"
        facts["write_status_scope"] = _code(item.get("write_status_scope")) or "business_action"
    return facts


def minimum_frame(item, ref, read, fits):
    facts = terminal_fields(item)
    minimum = {"ref": ref, "read": read, "prompt_terminal": facts["prompt_terminal"], "final": facts["final"]}
    if not fits(minimum):
        raise NotificationBudgetError()
    minimum = fit_fields(minimum, {"event": item["event"]}, fits)
    for key in ("answer_pending", "final_reason", "resets_in", "write_status", "write_status_scope"):
        if key in facts:
            minimum = fit_fields(minimum, {key: facts[key]}, fits)
    return minimum


def notification_body(item, *, fits, notification_id=None):
    """Return the body and whether details were omitted to meet the wire budget."""
    ref = {name: item.get(name) for name in ("task_id", "operation_id", "turn_id")}
    read = notification_entry(notification_id) if notification_id else wait_entry(ref)
    minimum = minimum_frame(item, ref, read, fits)
    required = {"source": "机枢院提醒", "event": item["event"], "ref": ref, "read": read, **terminal_fields(item)}
    interactions = interaction_fields(item)
    required.update(interactions)
    request_read = _request_read(item)
    if request_read:
        required["request_read"] = request_read
    diagnostics_read = diagnostics_read_entry(item)
    if diagnostics_read:
        required["diagnostics_read"] = diagnostics_read
    hint = action_hint(item)
    continuation = item.get("continuation_hint")
    presentation = {}
    completion = item["event"] == "completed" and not item.get("answer_pending") and not diagnostics_read
    if completion:
        # The native watch first line leads to the full, bound notification read.
        presentation = completion_fields(item, compact=notification_id is not None)
    elif full_hint := joined_hint(hint, continuation):
        presentation["hint"] = full_hint
    details = {}
    if reason := _code(item.get("reason")):
        details["reason"] = reason
    if recovery := item.get("recovery"):
        details.update(state="recovery_in_progress", recovery=recovery, message="任务正在恢复，请用 wait 核对原操作。")
    for field in ("state", "terminal_kind", "stop_reason", "kind", "quiet_phase", "business_state",
                  "write_status", "write_status_scope", "pending_requests_limitation"):
        if value := _code(item.get(field)):
            details[field] = value
    for field in ("prompt_terminal", "blocking"):
        if type(item.get(field)) is bool:
            details[field] = item[field]
    for field, limit in (("label", 40), ("role_note", 120)):
        if value := untrusted_excerpt(item.get(field), limit=limit):
            details[field] = value
    if summary := progress_summary(item.get("progress")):
        details["progress"] = summary
    if attribution := item.get("answer_attribution"):
        details["answer_attribution"] = attribution
    if business := item.get("business_outcome"):
        details["business_outcome"] = business
    if diagnostic := item.get("diagnostic_summary") or diagnostic_summary(item.get("diagnostic")):
        details["diagnostics"] = diagnostic
    full = {**presentation, **details, **required}
    if (configuration := item.get("turn_configuration")) is not None:
        shown = fit_fields(full, {"turn_configuration": configuration}, fits)
        if shown is not full:
            return shown, False
        full["details_truncated"] = True
    if fits(full):
        return full, "details_truncated" in full
    minimum = fit_fields(minimum, interactions, fits)
    minimum = fit_fields(minimum, {"source": required["source"]}, fits)
    if request_read:
        minimum = fit_fields(minimum, {"request_read": request_read}, fits)
    if required["prompt_terminal"] and "state" in details:
        minimum = fit_fields(minimum, {"state": details["state"]}, fits)
    if recovery:
        minimum = fit_fields(minimum, {"recovery": recovery}, fits)
    if completion:
        minimum = fit_fields(minimum, completion_fields(item, compact=True), fits)
    elif not diagnostics_read:
        short = REQUEST_REPLY_HINT if "request_read" in minimum else short_action_hint(item)
        minimum = fit_hint(minimum, short if request_read and "request_read" not in minimum else hint,
                           short, fits, continuation=continuation)
    minimum = fit_fields(minimum, {"details_truncated": True}, fits)
    if "diagnostics" in details:
        if "state" in details:
            minimum = fit_fields(minimum, {"state": details["state"]}, fits)
        minimum = fit_diagnostics(minimum, details["diagnostics"], fits)
    if diagnostics_read:
        minimum = fit_fields(minimum, {"diagnostics_read": diagnostics_read}, fits)
        minimum = fit_hint(minimum, hint, DIAGNOSTICS_READ_HINT, fits, continuation=continuation)
    if "answer_attribution" in details:
        minimum = fit_fields(minimum, {"answer_attribution": details["answer_attribution"]}, fits)
    for field in ("reason", "quiet_phase", "terminal_kind", "stop_reason", "write_status", "pending_requests_limitation"):
        if field in details:
            minimum = fit_fields(minimum, {field: details[field]}, fits)
    if required.get("prompt_terminal") and "label" in details:
        minimum = fit_fields(minimum, {"label": details["label"]}, fits)
    return minimum, True


def fit_quota_alert(body, alert, fits):
    """Only use spare bytes after the unmodified task frame has been selected."""
    if not alert or alert.get("level") not in ("warn", "pause"):
        return body
    compact = {key: alert[key] for key in ("level", "action", "window", "left")}
    return fit_fields(body, {"quota_alert": compact}, fits)


def notification_frame(item, *, ceiling, notification_id=None, quota_alert=None):
    fits = lambda body: ceiling is None or len(json_line(body)) <= ceiling
    body, _ = notification_body(item, fits=fits, notification_id=notification_id)
    return json_line(fit_quota_alert(body, quota_alert, fits))


def watch_item(item):
    if item["event"] not in events.SETTLED_KINDS or events.awaiting_recovery(item):
        return {**item, "continuation_hint": WATCH_REHANG}
    return item
