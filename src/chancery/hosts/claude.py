"""Claude hook settings, host receipt validation and bounded frame output."""

from enum import Enum, auto
import json
import os
import re
import select
import shlex
import sqlite3
import time

from chancery.api import caller_sessions
from chancery.common import dumps, fingerprint
from chancery.state.modeb_store import ModeBError
from . import READ_WRITE_TIMEOUT as READ_WRITE_TIMEOUT
from . import CLAUDE_CEILING_BYTES, events, write_busy
from .render import (
    action_hint, completion_fields, diagnostic_summary, fit_diagnostics, fit_fields, fit_hint,
    frame_with_configuration, interaction_fields, joined_hint, json_line, minimum_frame, progress_summary, short_action_hint,
    terminal_fields, untrusted_excerpt, wait_entry,
)

HOOK_TIMEOUT_SECONDS = 7200
WATCH_SECONDS = HOOK_TIMEOUT_SECONDS - 10
WATCH_POLL_SECONDS = .10
IDENTITY_SECONDS = 4
CONSUME_SECONDS = 4
CATCHUP_SECONDS = .35
REGISTRATION_SECONDS = 4
CLAUDE_END_TURN = (
    "提醒已绑定到本会话。现在简报已派发并结束当前调用轮，等提醒开启新一轮。"
    "完成提醒若已在本轮送达，沿原引用读取结果后交付。"
    "静止唤醒以 Claude Code 保留监听 hook 为前提。确认漏收时用 notification.read 回读原操作。"
)
CLAUDE_REHANG = "同一 Claude Code 会话的 Stop 或 PostToolUse 可接续监听。错过提醒可用 wait 回读原操作。"
TOOLS = {
    "watch": events.ARM_TOOLS,
    "consume": events.READ_TOOLS,
}
HINTS = {
    "needs_interaction": "用 status 读取原操作和当前待答。",
    "diagnostic": "用 wait 按原轮查看需要处理的诊断。",
    "failed": "用 status 或 wait 查阅原操作的出错原因。",
    "start_failed": "用 wait 核对原操作的启动失败和写出状态。",
    "start_unconfirmed": "用 wait 核对原操作的写出和开工证据。",
    "observation_ended": "用 wait 读原操作的 observation_end_basis。不要盲目重发。",
    "progress": "用 status 读取原操作的最新状态。",
    "stuck": "用 status 或 wait 核对原操作是否仍在运行。",
    "delivery_unknown": "上一条提醒的送达待证。请用 wait 查证同一原操作。",
    "watch_unavailable": "状态库暂忙，监听到期时仍有提醒待核对。请用 wait 查证原操作。",
    "watch_lost": "Claude Code 的监听已经退出。请用 wait 核对原操作。",
}

def hook_settings(command, state_dir, *, service="agent_chancery"):
    """Settings fragment for the same project and state root as the Claude MCP service."""
    prefix = "^mcp__" + re.escape(service) + "__"

    def definition(mode, timeout=5):
        entry = {
            "type": "command",
            "command": shlex.join([str(command), "hook", mode, "--state-dir", str(state_dir), "--service", service]),
            "timeout": timeout,
        }
        if mode == "watch":
            entry["asyncRewake"] = True
        return entry

    return {"hooks": {
        "UserPromptSubmit": [{"hooks": [definition("catchup")]}],
        "PreToolUse": [{"hooks": [definition("identity")]}],
        "PostToolUse": [
            {"matcher": prefix + "(status|wait|result)$", "hooks": [definition("consume")]},
            {"hooks": [definition("watch", HOOK_TIMEOUT_SECONDS)]},
        ],
        "Stop": [{"hooks": [definition("watch", HOOK_TIMEOUT_SECONDS)]}],
    }}


def retry_busy(deadline, action):
    while True:
        try:
            return action()
        except (sqlite3.OperationalError, ModeBError) as exc:
            remaining = deadline - time.monotonic()
            busy = exc.code == "busy" if isinstance(exc, ModeBError) else write_busy(exc)
            if not busy or remaining <= 0:
                raise
            time.sleep(min(WATCH_POLL_SECONDS, remaining))


def _receipt(call, sub, body, *, arm=False, proofs=None):
    result = {"ticket": sub["ticket"], "invocation_id": call.invocation_id, "state": "registered",
              "reason": "observe_original" if arm else "read_delivered_with_hook_proof",
              "fallback": "wait", "arm": arm, **events.ref(body)}
    if proofs:
        result["proofs"] = proofs
    if arm:
        result.update(hint=CLAUDE_REHANG, read=wait_entry(body))
    return result


def _mcp_tool(hook, service=None):
    tool_name = hook.get("tool_name")
    if not isinstance(tool_name, str) or not tool_name.startswith("mcp__"):
        return None
    # The known tool names contain no "__", while the service name may contain it.
    host, _, tool = tool_name.removeprefix("mcp__").rpartition("__")
    if host and (service is None or host == service):
        return tool
    return None


def _has_tool_use_id(hook):
    value = hook.get("tool_use_id")
    return isinstance(value, str) and 0 < len(value) <= 1024


def _identity_target(hook, service):
    if hook.get("hook_event_name") != "PreToolUse" or not service or not _has_tool_use_id(hook):
        return None
    tool = _mcp_tool(hook, service)
    session = caller_sessions.claude_session_id(hook.get("session_id"))
    if tool and session:
        return tool, session
    return None


def _post_tool(hook, mode, service):
    if not isinstance(hook, dict) or hook.get("hook_event_name") != "PostToolUse":
        return None
    tool = _mcp_tool(hook, service)
    session = hook.get("session_id")
    if tool in TOOLS[mode] and _has_tool_use_id(hook) and isinstance(session, str) and 0 < len(session) <= 1024:
        return tool
    return None


def needs_hook_state(hook, mode, service):
    if not isinstance(hook, dict):
        return False
    if mode in {"catchup", "identity"}:
        return _sync_session(hook, mode, service) is not None
    # A verified session can have a watch to rehang at either boundary.
    if mode == "watch" and service and hook.get("hook_event_name") in ("PostToolUse", "Stop"):
        if caller_sessions.claude_session_id(hook.get("session_id")):
            return True
    return _post_tool(hook, mode, service) is not None


def _sync_session(hook, mode, service):
    event = "PreToolUse" if mode == "identity" else "UserPromptSubmit"
    if service and hook.get("hook_event_name") == event:
        return caller_sessions.claude_session_id(hook.get("session_id"))
    return None


def hook_payload(hook, mode, service=None):
    from chancery.api.receipts import claude_wakeups, hook_text

    tool = _post_tool(hook, mode, service)
    if tool is None:
        return None
    if (text := hook_text(hook)) is None:
        return None
    try:
        body = json.loads(text)
        sha = fingerprint(body)
        values = [(tool, item, wake, sha) for item, wake in claude_wakeups(body)
                  if isinstance(wake.get("ticket"), str) and isinstance(wake.get("invocation_id"), str)]
        if mode == "consume" or len(values) == 1 or body.get("receipt_format") == "compact-v1":
            return values
    except (ValueError, TypeError, AttributeError, UnicodeError, RecursionError):
        return None



def _frame(item, *, encode=json_line, other_read=None):
    """Return the UTF-8 line and any size-based fallback reason."""
    event = item["event"]
    kind = item.get("kind")
    interaction = interaction_fields(item)
    ref = events.ref(item)
    read = wait_entry(item)
    fits = lambda body: CLAUDE_CEILING_BYTES is None or len(encode(body)) <= CLAUDE_CEILING_BYTES
    minimum = minimum_frame(item, ref, read, fits)
    request = interaction.pop("request_id", None)
    if request:
        ref = {**ref, "request_id": request}
    required = {"event": event, "ref": ref, "read": read, **interaction, **terminal_fields(item)}
    public = dict(required)
    completion = event == "completed" and not item.get("answer_pending")
    if completion:
        public.update(completion_fields(item))
    elif event == "completed":
        public["hint"] = action_hint(item)
    else:
        public["hint"] = HINTS["diagnostic" if kind == "diagnostic" else event]
    if recovery := item.get("recovery"):
        public.update(state="recovery_in_progress", recovery=recovery, hint="任务正在恢复，请用 wait 核对原操作。")
    if reason := item.get("reason"):
        public["reason"] = reason
        if reason == "error":
            public["hint"] = "用 status 或 wait 查阅原操作的出错原因。"
    if label := untrusted_excerpt(item.get("label"), limit=40):
        public["label"] = label
    if event in {"progress", "stuck"}:
        if summary := progress_summary(item.get("progress")):
            public["progress"] = summary
    if event == "stuck":
        public["quiet_phase"] = item["quiet_phase"]
    if request:
        if limitation := item.get("pending_requests_limitation"):
            public["pending_requests_limitation"] = limitation
    if event in {"observation_ended", "start_failed", "start_unconfirmed"}:
        if basis := item.get("observation_end_basis"):
            public["observation_end_basis"] = basis
    if event in TERMINAL_EVENTS:
        public.update({key: item[key] for key in ("state", "terminal_kind", "stop_reason", "business_state",
                                                 "business_outcome") if key in item})
    if diagnostics := item.get("diagnostic_summary") or diagnostic_summary(item.get("diagnostic")):
        public["diagnostics"] = diagnostics
        public.update({key: item[key] for key in ("state", "prompt_terminal") if key in item and key not in required})
    public.update({key: item[key] for key in ("kind", "blocking", "answer_attribution") if key in item})
    hint = action_hint(item) or public["hint"]
    continuation = None
    if event not in TERMINAL_EVENTS or events.awaiting_recovery(item):
        continuation = CLAUDE_REHANG
    elif item.get("other_watches"):
        continuation = "同一会话还有原操作在监听，结束本轮时由 Stop 接续。"
    public["hint"] = joined_hint(hint, continuation)
    if event == "stuck":
        public.update({key: item[key] for key in ("write_status", "prompt_terminal") if key in item and key not in required})
    if other_read is not None:
        public["other_read"] = other_read
    reason = None
    frame = frame_with_configuration(public, item, CLAUDE_CEILING_BYTES, encode=encode, continuation=continuation)
    if CLAUDE_CEILING_BYTES is not None and len(frame) > CLAUDE_CEILING_BYTES:
        fields = ("quiet_phase", "write_status")
        if required["prompt_terminal"] or event in TERMINAL_EVENTS:
            fields += ("state", "terminal_kind", "stop_reason")
        if recovery:
            fields += ("state", "recovery")
        minimum = fit_fields(minimum, {"ref": ref, **interaction}, fits)
        minimum = fit_fields(minimum, {key: public[key] for key in fields if key in public}, fits)
        short = completion_fields(item, compact=True)["hint"] if completion else short_action_hint(item)
        minimum = fit_hint(minimum, hint, short, fits, continuation=continuation)
        if other_read is not None:
            minimum = fit_fields(minimum, {"other_read": other_read}, fits)
        minimum = fit_fields(minimum, {"details_truncated": True}, fits)
        if diagnostics:
            facts = {key: public[key] for key in ("state", "prompt_terminal") if key in public}
            minimum = fit_fields(minimum, facts, fits)
        frame = encode(fit_diagnostics(minimum, diagnostics, fits))
        reason = "frame_too_large"
    return frame, reason


class _WriteOutcome(Enum):
    COMPLETE = auto()
    FAILED = auto()
    PARTIAL = auto()
    RESELECT = auto()


def _write_frame(stream, frame, deadline):
    remaining = memoryview(frame)
    try:
        fd = stream.fileno()
        poll = select.poll()
        poll.register(fd, select.POLLOUT)
        # Wait explicitly on a full blocking pipe before attempting the first write.
        blocked = os.get_blocking(fd) and not poll.poll(0)
        while remaining:
            if blocked:
                budget = deadline - time.monotonic()
                if budget <= 0:
                    break
                if not poll.poll(max(1, int(budget * 1000))):
                    continue
                if len(remaining) == len(frame):
                    return _WriteOutcome.RESELECT
                # The prefix is already in the pipe, so continue writing the same line.
                blocked = False
            if time.monotonic() >= deadline:
                break
            try:
                count = os.write(fd, remaining)
            except BlockingIOError:
                blocked = True
                continue
            if count == 0:
                break
            remaining = remaining[count:]
    except (OSError, ValueError):
        pass
    if not remaining:
        return _WriteOutcome.COMPLETE
    return _WriteOutcome.FAILED if len(remaining) == len(frame) else _WriteOutcome.PARTIAL


TERMINAL_EVENTS = events.SETTLED_KINDS


def _catchup_context(message, hook_event):
    return json_line({"hookSpecificOutput": {
        "hookEventName": hook_event, "additionalContext": dumps(message),
    }})




def hook(state, mode, payload, stderr, *, stdout=None, service=None, deadline=None):
    from .modeb_claude import hook as observe_hook

    if not isinstance(payload, dict):
        return 0
    window = {"watch": WATCH_SECONDS, "identity": IDENTITY_SECONDS,
              "consume": CONSUME_SECONDS, "catchup": CATCHUP_SECONDS}[mode]
    deadline = deadline if deadline is not None else time.monotonic() + window
    return observe_hook(state, mode, payload, stderr, stdout=stdout, service=service, deadline=deadline)
