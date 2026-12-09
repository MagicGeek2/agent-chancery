"""Claude hook receipts and one-time delivery of each original event revision."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import datetime
from enum import Enum, auto
import json
import os
import re
import select
import shlex
import sqlite3
import time
from uuid import uuid4

from chancery.api import caller_sessions
from chancery.common import dumps, fingerprint, utc_now
from chancery.permissions.projection import latest_frontier, public_review
from chancery.state.journal import projected_tail_matches
from chancery.state.modeb_store import ModeBState
from . import CLAUDE_CEILING_BYTES, READ_WRITE_TIMEOUT, write_busy
from . import claude_liveness, events, notifications, wake_plan
from .render import (
    NotificationBudgetError, action_hint, completion_fields, diagnostic_summary, fit_diagnostics, fit_fields, fit_hint,
    frame_with_configuration, interaction_fields, joined_hint, json_line, minimum_frame, progress_summary, short_action_hint,
    terminal_fields, untrusted_excerpt, wait_entry,
)

HOOK_TIMEOUT_SECONDS = wake_plan.WATCH_WINDOW_SECONDS
WATCH_SECONDS = HOOK_TIMEOUT_SECONDS - 10
WATCH_POLL_SECONDS = .10
PROGRESS_POLL_SECONDS = .5
REVIEW_WAIT_SECONDS = .30
REVIEW_POLL_SECONDS = .05
IDENTITY_SECONDS = 4
CONSUME_SECONDS = 4
CATCHUP_SECONDS = .35
REGISTRATION_SECONDS = 4
WATCH_DRAIN_SECONDS = 5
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
QUIET_REASONS = {
    "waiting_start": "原轮已写出，5 分钟未观察到开工。",
    "model": "模型处理阶段已静默 15 分钟。",
    "tool": "工具运行阶段已静默 30 分钟。",
    "other": "原轮已静默 5 分钟。",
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
        except sqlite3.OperationalError as exc:
            remaining = deadline - time.monotonic()
            if not write_busy(exc) or remaining <= 0:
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


def decorate(state, call, body):
    if call.tool in events.READ_TOOLS:
        _decorate_read(state, call, body)
    elif call.tool in events.ARM_TOOLS:
        items = [item for item in events.rpc_bodies(body)
                 if item.get("operation_id") and item.get("task_id") and not item.get("replayed")]
        if items:
            def register():
                hook_session = call.claude_hook_session_id
                try:
                    with state.write(timeout=READ_WRITE_TIMEOUT) as db:
                        return [_decorate_arm(db, call, item) for item in items]
                except BaseException:
                    call.claude_hook_session_id = hook_session
                    raise
            receipts = retry_busy(time.monotonic() + REGISTRATION_SECONDS, register)
            for item, receipt in zip(items, receipts):
                if receipt is not None:
                    item["claude_wakeup"] = receipt
    return body


def _subscription(db, body):
    table = "codex_host_subscription" if body.get("provider") == "codex" else "host_subscription"
    row = db.execute(f"SELECT * FROM {table} WHERE host='claude' AND operation_id=?", (body["operation_id"],)).fetchone()
    return row if row is None or table == "host_subscription" else dict(row) | {"provider": "codex"}


def _decorate_read(state, call, body):
    proven = []
    watch_status = []
    session = _reminder_session(call) if call.tool == "status" else None
    with state.read() as db:
        for item in events.rpc_bodies(body):
            if not item.get("operation_id") or not item.get("task_id"):
                continue
            sub = _subscription(db, item)
            if sub is None or not sub["host_session"]:
                continue
            if call.tool == "status" and (session == sub["host_session"] or
                    json.loads(sub["binding_json"]).get("connection_id") == call.log.connection_id):
                watch_status.append((sub, item))
            matching = [(key, rev, event) for key, rev, event in events.candidates(db, sub)
                        if events.matches_read(event, item, call.tool)]
            if matching:
                proven.append((sub, item, matching))
    for sub, item in watch_status:
        try:
            claude_liveness.inspect(state, dict(sub), via="status")
        except (OSError, sqlite3.Error, RuntimeError):
            pass
        with state.read() as db:
            if loss := wake_plan.loss_status(db, dict(sub)):
                item["claude_watch"] = loss
    if not proven:
        return
    try:
        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
            call.ensure_durable(db)
            for sub, _, matching in proven:
                events.save(db, sub["ticket"], matching)
    except sqlite3.OperationalError as exc:
        if not write_busy(exc):
            raise
        return
    for sub, item, matching in proven:
        proofs = [{"event_key": key, "event_revision": rev, "proof": str(uuid4())} for key, rev, _ in matching]
        item["claude_wakeup"] = _receipt(call, sub, item, proofs=proofs)


def _decorate_arm(db, call, body):
    sub = _subscription(db, body)
    if sub is None:
        if call.tool == "respond":
            return
        call.ensure_durable(db)
        caller_sessions.observe_arm(db, call, body["task_id"])
        ticket = str(uuid4())
        session = _reminder_session(call)
        table = "codex_host_subscription" if body.get("provider") == "codex" else "host_subscription"
        db.execute(f"INSERT INTO {table} VALUES(?, 'claude', ?, ?, ?, ?, ?)",
                   (ticket, session, call.invocation_id, body["task_id"], body["operation_id"],
                    dumps({"tool": call.tool, "tool_use_id": call.host_meta("claudecode/toolUseId"),
                           "connection_id": call.log.connection_id})))
        sub = _subscription(db, body)
        if session:
            _register_direct(db, sub, call.log.connection_id)
            # A matched PreToolUse already bound this invocation. Stop can pick
            # up the plan once the originating reply is durably published.
            wake_plan.register(db, dict(sub) | {"provider": body["provider"]}, watch_seconds=WATCH_SECONDS)
    call.ensure_durable(db)
    receipt = _receipt(call, sub, body, arm=True)
    if sub["host_session"] and (plan := wake_plan.open_plan(db, dict(sub))):
        receipt["watch_until"] = plan["watch_until"]
    return receipt


def _register_direct(db, sub, connection):
    scope = dict(sub)
    if (task := wake_plan.task_for(db, scope)) is not None:
        scope["provider"] = task["provider"]
        return notifications.register_direct(db, notifications.operation_of(scope), sub, connection,
                                             wake_plan.interval(task))


def _reminder_session(call):
    owner = caller_sessions.for_call(call)
    if owner.process_session_id is None:
        # The native tool-use ID has already matched a fresh PreToolUse record.
        return owner.hook_session_id
    return owner.session_id


def public_subscription(db, call, body):
    session = _reminder_session(call)
    if session and (body.get("claude_wakeup", {}).get("arm") or body.get("replayed")):
        sub = _subscription(db, body)
        if sub is not None and sub["host_session"] == session:
            plan = wake_plan.open_plan(db, dict(sub) | {"provider": body["provider"]})
            if (plan is not None and plan["closed_at"] is None and plan["watch_until"] is not None
                    and not wake_plan.expired(plan, wake_plan.now())):
                if body.get("replayed") and not wake_plan.verified_origin(db, sub):
                    return None, None, "origin_reply_unverified"
                if body.get("replayed") and _has_unknown_claim(db, sub):
                    return None, None, "notification_delivery_unknown"
                return (notifications.direct_subscription(db, notifications.operation_of(body), "claude",
                                                          session, call.log.connection_id), plan["watch_until"], None)
            if body.get("replayed") and plan is not None:
                return None, None, "watch_window_ended"
    return None, None, None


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


@contextmanager
def _watch_write(state, deadline):
    with ExitStack() as scope:
        while True:
            remaining = max(0, deadline - time.monotonic())
            try:
                db = scope.enter_context(state.write(timeout=min(READ_WRITE_TIMEOUT, remaining)))
                break
            except sqlite3.OperationalError as exc:
                remaining = deadline - time.monotonic()
                if not write_busy(exc) or remaining <= 0:
                    raise
                time.sleep(min(WATCH_POLL_SECONDS, remaining))
        yield db


def _verified(state, hook, mode, parsed, *, shared=False, deadline=None, until=None):
    from chancery.api.receipts import matches_frame

    tool, body, wake, sha = parsed
    watch_deadline = deadline
    if deadline is None:
        deadline = time.monotonic() + .5
    while True:
        with state.read() as db:
            row = db.execute("SELECT * FROM call_audit WHERE invocation_id=?", (wake["invocation_id"],)).fetchone()
            if row is None or row["tool"] != tool:
                return None
            mixed = mode == "consume" and tool == "wait" and row["operation_id"] is None
            if not mixed and row["operation_id"] != wake.get("operation_id"):
                return None
            out = json.loads(row["output_json"])
            expected_id = (out.get("client_meta") or {}).get("claudecode/toolUseId")
            if expected_id is not None and expected_id != hook["tool_use_id"]:
                return None
            if row["published_seq"] is not None:
                if (not out.get("flushed") or out.get("frame_bytes") != out.get("bytes_written")
                        or out.get("host_body_sha256") != sha):
                    return None
                if out.get("wire_sha256") and not matches_frame(json.loads(row["rpc_id_json"]), hook, out):
                    return None
                break
        if time.monotonic() >= deadline:
            return None
        time.sleep(min(.02, max(0, deadline - time.monotonic())))
    write = (state.write(timeout=READ_WRITE_TIMEOUT if mode == "watch" else None)
             if watch_deadline is None else _watch_write(state, watch_deadline))
    with write as db:
        table = "codex_host_subscription" if body.get("provider") == "codex" else "host_subscription"
        sub = _subscription(db, body)
        if sub is None or sub["ticket"] != wake["ticket"] or sub["task_id"] != wake.get("task_id"):
            return None
        caller_sessions.observe_verified(db, row, out, hook, body)
        if mode == "watch":
            if wake.get("arm") is not True:
                return None
            if tool != "respond" and sub["origin_invocation_id"] != row["invocation_id"]:
                return None
            binding = json.loads(sub["binding_json"])
            if tool != "respond" and binding.get("tool_use_id") not in (None, hook["tool_use_id"]):
                return None
            if sub["host_session"] is None and tool != "respond":
                binding["tool_use_id"] = hook["tool_use_id"]
                db.execute(f"UPDATE {table} SET host_session=?,binding_json=? "
                           "WHERE ticket=? AND host_session IS NULL",
                           (hook["session_id"], dumps(binding), sub["ticket"]))
                sub = dict(sub) | {"host_session": hook["session_id"]}
        if sub["host_session"] == hook["session_id"]:
            bound = dict(sub)
            if mode == "watch":
                if shared:
                    _register_direct(db, bound, json.loads(sub["binding_json"]).get("connection_id"))
                wake_plan.register(db, bound, arm_sequence=row["published_seq"] if shared else None,
                                   watch_seconds=WATCH_SECONDS if shared else None, until=until, rearm=tool == "respond")
            return bound
    return None


@contextmanager
def _watch_lock(state, ticket, *, handoff=False):
    with claude_liveness.lease(state, ticket, handoff=handoff) as fd:
        yield fd is not None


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


def _permission_delivery_evidence(db, store, item, revision):
    request = db.execute("""
        SELECT i.*, t.consumed_seq, t.head_json
        FROM interaction i JOIN task t USING(task_id)
        WHERE i.request_id=? AND i.task_id=? AND i.operation_id=? AND i.turn_id=? AND i.state='pending'
          AND t.active_operation_id=i.operation_id
        """, (item["request_id"], item["task_id"], item["operation_id"], item["turn_id"])).fetchone()
    if request is None or str(request["generation"]) != revision:
        return {"review_generation": None, "review_status": None,
                "fallback_reason": "request_binding_unverified"}
    facts = json.loads(request["review_json"])
    evidence = {"review_generation": facts.get("review_generation"),
                "review_status": (facts.get("permission_review") or {}).get("status")}
    if facts["kind"] != "permission":
        reason = "question"
    elif (review := public_review(None, facts, request["generation"])) is None:
        reason = "review_unpublished"
    elif review["status"] != "ready":
        reason = review["status"]
    elif review["latest_native_frontier"] != latest_frontier(db, request, facts):
        reason = "review_frontier_mismatch"
    elif not projected_tail_matches(db, store, request):
        reason = "journal_tail_unverified"
    else:
        reason = "permission_request_reference"
    return {**evidence, "fallback_reason": reason}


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


def _reason(item):
    event = item["event"]
    if item.get("recovery"):
        return "recovery_in_progress"
    if item.get("kind") == "diagnostic":
        return "diagnostic"
    if event == "needs_interaction":
        return "question" if item.get("kind") == "question" else "approval"
    if event in TERMINAL_EVENTS:
        if event in {"failed", "start_failed"} or item["state"] == "failed":
            return "error"
        if item["state"] in {"cancelled", "interrupted", "closed"}:
            return item["state"]
        return "completion" if event == "completed" else event
    return event


@dataclass
class _WatchView:
    pending: list
    wait: bool
    plan: sqlite3.Row | None = None
    task: sqlite3.Row | None = None
    interval: int | None = None
    retire: bool = False


def _scan(db, sub, at, *, state=None, seen=None):
    plan = wake_plan.open_plan(db, sub)
    if plan is not None and plan["closed_at"] is not None:
        return _WatchView([], False)
    expired = plan is not None and wake_plan.expired(plan, at)
    current = list(events.candidates(db, sub, include_observed_at=plan is not None))
    task = wake_plan.task_for(db, sub)
    active_operation = task is not None and task["active_operation_id"] == sub["operation_id"]
    operation = binding = recovery = None
    if task is not None:
        operation = notifications.operation_of({**dict(sub), "provider": task["provider"]})
        binding = notifications.direct_subscription(db, operation, "claude", sub["host_session"],
                                                    json.loads(sub.get("binding_json", "{}")).get("connection_id"))
        if notifications.revoked(db, operation) or binding is not None and binding["state"] != "active":
            return _WatchView([], False)
        if state is not None:
            recovery = notifications.operation_recovery(db, state, operation)
    interval = wake_plan.interval(task) if task is not None else None
    retire = False
    if expired:
        # The original terminal can be in the window even if its answer was
        # verified later. The same subscription still owns that completion.
        current = [(key, revision, item) for key, revision, item in current
                   if any(item.get(field) is not None and item[field] <= plan["watch_until"]
                          for field in ("observed_at", "native_terminal_at"))
                   or (seen is not None and (key, revision) in seen)]
    if recovery is not None and not expired:
        current = list(events.recovery_candidates(db, operation, recovery, current))
    answer_pending = operation is not None and events.codex_completion_pending(db, operation)
    if plan is None:
        # An ended observation alone does not keep a hook without a wake plan running.
        wait = (not current or answer_pending or recovery is not None
                or any(item.get("answer_pending") is True for _, _, item in current))
    else:
        awaiting = answer_pending or any(events.awaiting_recovery(item) for _, _, item in current)
        ended = any(item["event"] in TERMINAL_EVENTS and not events.awaiting_recovery(item)
                    for _, _, item in current)
        wait = not expired and not ended and (active_operation or awaiting or recovery is not None)
        handoff = (expired and task is not None
                   and (answer_pending or plan["watch_rehang_pending"]
                        and task["current_operation_id"] == sub["operation_id"]))
        retire = not wait and not handoff
    if ((wait or expired) and recovery is None and active_operation
            and (plan is not None or binding is not None or interval is not None)
            and not any(item.get("blocking", True) or item["event"] in TERMINAL_EVENTS for _, _, item in current)):
        observed_at = datetime.fromisoformat(plan["watch_until"]) if expired else at
        if plan is not None and interval is not None:
            live = wake_plan.live_events(db, plan, task, observed_at)
        elif (origin := events.original(db, operation)) is not None:
            scope = {"task_id": operation.task_id, "operation_id": operation.operation_id, "provider": operation.provider}
            live = events.live(db, scope, task, origin, observed_at, interval)
        else:
            live = ()
        current.extend(event for event in live if not expired or event[0] == "stuck")
    ticket = sub["ticket"]
    pending = []
    for key, revision, item in current:
        row = events.event_row(db, ticket, key, revision)
        if row is None or (row["delivery_claim_json"] is None and row["consumption_json"] is None):
            pending.append((key, revision, item))
    return _WatchView(pending, wait, plan, task, interval, retire)


@dataclass
class _Claim:
    table: str
    subscription: dict
    key: str
    revision: str
    claim: str
    frame: bytes
    direct_claim: tuple[str, str] | None = None
    previous_due: str | None = None
    rehang: bool = False
    settle: bool = False
    output_source: str = "claude_hook_stderr"

    def record(self, db, outcome):
        ticket = self.subscription["ticket"]
        phase = {_WriteOutcome.COMPLETE: "host_received", _WriteOutcome.PARTIAL: "delivery_unknown"}.get(
            outcome, "not_sent")
        saved = None if phase == "not_sent" else dumps({**json.loads(self.claim), "delivery_state": phase})
        changed = db.execute(f"""
            UPDATE {self.table} SET delivery_claim_json=?
            WHERE ticket=? AND event_key=? AND event_revision=? AND delivery_claim_json=?
        """, (saved, ticket, self.key, self.revision, self.claim)).rowcount
        if not changed:
            return
        if self.direct_claim is not None:
            notice, token = self.direct_claim
            events.record_direct(db, (notice,), token, phase,
                                 {"source": self.output_source, "frame_bytes": len(self.frame)})
        if phase == "not_sent" and self.previous_due is not None:
            db.execute("UPDATE v025_wake_plan SET progress_due_at=? WHERE ticket=?", (self.previous_due, ticket))
        if phase == "host_received":
            if self.rehang:
                wake_plan.set_rehang_pending(db, self.subscription, True)
            if self.settle:
                wake_plan.retire(db, ticket)


def _has_unknown_claim(db, sub, *, unreported=False):
    table = events.event_table(db, sub["ticket"])
    return db.execute(f"""
        SELECT * FROM {table} WHERE ticket=?
          AND json_extract(delivery_claim_json,'$.delivery_state') IN ('claimed','delivery_unknown')
          AND (NOT ? OR json_extract(delivery_claim_json,'$.unknown_reported') IS NULL)
          AND consumption_json IS NULL
        LIMIT 1
    """, (sub["ticket"], unreported)).fetchone()


def _reconcile_claim(db, sub, orphan, *, encode=json_line, other_read=None):
    ticket = sub["ticket"]
    claim = json.loads(orphan["delivery_claim_json"])
    claim["delivery_state"] = "delivery_unknown"
    claim["unknown_reported"] = True
    table = events.event_table(db, ticket)
    db.execute(f"""
        UPDATE {table} SET delivery_claim_json=?
        WHERE ticket=? AND event_key=? AND event_revision=?
    """, (dumps(claim), ticket, orphan["event_key"], orphan["event_revision"]))
    if claim.get("direct_notice"):
        events.record_direct(db, (claim["direct_notice"],), claim["token"], "delivery_unknown",
                             {"source": claim.get("output_source", "claude_hook_stderr"),
                              "reason": "watch_exited_before_receipt"})
    if orphan["consumption_json"] is None:
        return _frame({**json.loads(orphan["orig_ref_json"]), "event": "delivery_unknown"},
                      encode=encode, other_read=other_read)[0]


def _claim(db, state, sub, view, invocation, hook_event, deadline, review_deadlines, at, *, other_watches=False,
           output_source="claude_hook_stderr", encode=json_line, other_read=None):
    ticket = sub["ticket"]
    retry_at = None
    startup = json.loads(view.task["startup_json"]) if view.task is not None else {}
    prepared = []
    for key, revision, item in view.pending:
        notice_reason = _reason(item)
        if notice_reason == "stuck" and item.get("write_status") not in {None, "written"}:
            reason = "原操作已受理，5 分钟未观察到开工。"
        else:
            reason = QUIET_REASONS[item["quiet_phase"]] if notice_reason == "stuck" else notice_reason
        item = {**item, "reason": reason}
        item.pop("observed_at", None)
        item.pop("native_terminal_at", None)
        if isinstance(label := startup.get("label"), str) and 0 < len(label) <= 40:
            item["label"] = label
        prepared.append((key, revision, item))
    events.save(db, ticket, prepared)
    table = events.event_table(db, ticket)
    for key, revision, item in prepared:
        evidence = {}
        if events.request_event(item):
            item = {**item, "generation": int(revision)}
            if sub.get("provider") == "codex":
                evidence = {"fallback_reason": "codex_request_reference"}
            elif view.interval is not None:
                evidence = {"fallback_reason": "progress_watch_request_reference"}
            else:
                evidence = _permission_delivery_evidence(db, state.store, item, revision)
            if evidence.get("fallback_reason") == "review_unpublished":
                current = time.monotonic()
                until = review_deadlines.setdefault((ticket, key, revision),
                    min(current + REVIEW_WAIT_SECONDS, deadline - WATCH_POLL_SECONDS))
                if current < until:
                    again = min(until, current + REVIEW_POLL_SECONDS)
                    retry_at = again if retry_at is None else min(retry_at, again)
                    continue
                evidence["fallback_reason"] = "review_unpublished_timeout"
            item = events.request_guidance(state, db, item)
        detail = events.reminder_turn_fields(db, item, provider=sub.get("provider"))
        frame, fallback = _frame({**item, **detail, "other_watches": other_watches},
                                 encode=encode, other_read=other_read)
        if fallback:
            evidence["fallback_reason"] = fallback
        claim = {"source": "hook_watch", "invocation_id": invocation, "hook_event": hook_event,
                 "session_id": sub["host_session"], "claimed_at": utc_now(),
                 "reason": _reason(item), "delivery_state": "claimed", **evidence}
        if output_source != "claude_hook_stderr":
            claim["output_source"] = output_source
        token = uuid4().hex
        direct = events.claim_direct(db, ticket, key, revision, token)
        if direct:
            claim.update(direct_notice=direct, token=token)
        claim = dumps(claim)
        db.execute(f"UPDATE {table} SET delivery_claim_json=? WHERE ticket=? AND event_key=? AND event_revision=?",
                   (claim, ticket, key, revision))
        result = _Claim(table, sub, key, revision, claim, frame, output_source=output_source)
        if direct:
            result.direct_claim = direct, token
        if view.plan is not None and item["event"] == "progress" and not item.get("recovery"):
            result.previous_due = view.plan["progress_due_at"]
            wake_plan.advance(db, ticket, view.interval, at)
        if view.plan is not None and (key in {"progress", "stuck", "diagnostic"} or events.awaiting_recovery(item)):
            # The next watcher can consume this only after we release the ticket lock.
            result.rehang = True
        if view.plan is not None and item["event"] in TERMINAL_EVENTS and not events.awaiting_recovery(item):
            result.settle = True
        return result, retry_at
    return None, retry_at


def _record_delivery(state, claim, outcome, deadline):
    def record():
        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
            claim.record(db, outcome)
    try:
        retry_busy(deadline, record)
    except (OSError, RuntimeError, sqlite3.Error):
        # A later lease reconciles this reservation without sending it again.
        return False
    return True


def _catchup_claim(state, sub, marker, hook_event, output_source, *, encode, other_read):
    at = wake_plan.now()
    try:
        with state.read() as db:
            view = _scan(db, sub, at, state=state)
            pending = view.pending or _has_unknown_claim(db, sub, unreported=True)
        claude_liveness.note_loss(state, sub, marker, "hook")
        if not pending:
            return None, None
        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
            if orphan := _has_unknown_claim(db, sub, unreported=True):
                return None, _reconcile_claim(db, sub, orphan, encode=encode, other_read=other_read)
            view = _scan(db, sub, at, state=state)
            # Supply the original request reference immediately if its review is still publishing.
            selected, _ = _claim(db, state, sub, view, str(uuid4()), hook_event, time.monotonic(), {}, at,
                                 output_source=output_source, encode=encode, other_read=other_read)
            return selected, selected.frame if selected is not None else None
    except sqlite3.OperationalError as exc:
        if not write_busy(exc):
            raise
        # The published subscription still identifies the original wait.
        return None, _frame({**sub, "event": "watch_lost", "turn_id": None},
                            encode=encode, other_read=other_read)[0]


def _catchup_context(message, hook_event):
    return json_line({"hookSpecificOutput": {
        "hookEventName": hook_event, "additionalContext": dumps(message),
    }})


def _catch_up(state, subscriptions, output, hook_event, deadline, *, foreground):
    """Deliver at a host boundary when no live listener owns the original plan."""
    source = "claude_hook_context" if foreground else "claude_hook_stderr"
    encode = (lambda message: _catchup_context(message, hook_event)) if foreground else json_line
    for sub in subscriptions:
        if time.monotonic() >= deadline:
            break
        with claude_liveness.lease(state, sub["ticket"], create=False) as fd:
            if fd is None or not (marker := claude_liveness.abandoned_marker(state, sub, fd)):
                continue
            # Only one native async hook frame is emitted. Keep other reads when they fit.
            refs = [{"task_id": item["task_id"], "operation_id": item["operation_id"]}
                    for item in subscriptions if item["ticket"] != sub["ticket"]]
            other_read = {"tool": "wait", "arguments": {"seconds": 0, "tasks": refs}} if refs else None
            try:
                selected, frame = _catchup_claim(state, sub, marker, hook_event, source,
                                                  encode=encode, other_read=other_read)
            except NotificationBudgetError as exc:
                selected, frame = None, encode({"event": exc.code})
                if len(frame) > CLAUDE_CEILING_BYTES:
                    return 0
            if frame is None:
                continue
            outcome = _write_frame(output, frame, deadline)
            if selected is not None:
                selected.frame = frame
                _record_delivery(state, selected, outcome, deadline)
            return 2 if not foreground and outcome is _WriteOutcome.COMPLETE else 0
    return None


def _watch(state, subscriptions, invocation, stderr, hook_event, *, shared, deadline, until,
           handoff_tickets, audit_wait=None):
    with ExitStack() as locks:
        active = {}
        waiting = {}
        new_leases = set()
        seen = {}

        def primary(lease, sub):
            return lease.enter_context(claude_liveness.owner(
                state, sub, tracked=shared, reconcile=lambda action: retry_busy(deadline, action),
            ))

        def orderly_exit(outcome):
            if outcome is _WriteOutcome.COMPLETE:
                for _, _, holder in active.values():
                    holder.orderly_exit = True
                return 2
            return 0

        def take(sub):
            ticket = sub["ticket"]
            lease = locks.enter_context(ExitStack())
            if holder := primary(lease, sub):
                active[ticket] = sub, lease, holder
                new_leases.add(ticket)
            elif (shared and (hook_event == "Stop" or ticket in handoff_tickets)
                  and lease.enter_context(_watch_lock(state, ticket, handoff=True))):
                # One same-session Stop or original PostToolUse can take over.
                waiting[ticket] = sub, lease
            else:
                lease.close()

        for sub in subscriptions:
            take(sub)
        review_deadlines = {}
        drain_until = deadline + WATCH_DRAIN_SECONDS
        busy_sub = None
        while active or waiting or audit_wait is not None:
            if time.monotonic() >= drain_until:
                if busy_sub is not None:
                    item = {**events.ref(dict(busy_sub) | {"turn_id": None}), "event": "watch_unavailable"}
                    return orderly_exit(_write_frame(stderr, _frame(item)[0], drain_until + WATCH_POLL_SECONDS))
                break
            if audit_wait is not None:
                try:
                    ready, pending = audit_wait()
                except sqlite3.OperationalError as exc:
                    if not write_busy(exc):
                        raise
                else:
                    for sub in ready:
                        take(sub)
                    if not pending or time.monotonic() >= deadline:
                        audit_wait = None
            for ticket, (sub, handoff) in waiting.copy().items():
                lease = ExitStack()
                if holder := primary(lease, sub):
                    locks.enter_context(lease)
                    active[ticket] = sub, lease, holder
                    new_leases.add(ticket)
                    handoff.close()
                    del waiting[ticket]
                else:
                    lease.close()
            at = wake_plan.now()
            retry_at = None
            planned_only = True
            selected = None
            warning = None
            busy_sub = None
            for ticket, (sub, lease, holder) in active.copy().items():
                in_window = seen.setdefault(ticket, set())
                new = ticket in new_leases
                try:
                    with state.read() as db:
                        view = _scan(db, sub, at, state=state, seen=in_window)
                        orphan = _has_unknown_claim(db, sub, unreported=True) if new else None
                        renew = shared and new and wake_plan.needs_renewal(db, sub)
                        limit = shared and new and view.plan is not None and (
                            view.plan["watch_until"] is not None and view.plan["watch_until"] > until)
                    if view.plan is not None and not wake_plan.expired(view.plan, at):
                        in_window.update((key, revision) for key, revision, item in view.pending
                                         if item["event"] != "progress")
                    planned_only &= view.interval is not None
                    candidate, again = None, None
                    if renew or limit or orphan or view.pending or view.retire:
                        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
                            if renew:
                                wake_plan.renew(db, sub, until)
                            elif limit:
                                wake_plan.limit(db, sub, until)
                            if orphan is not None and (orphan := _has_unknown_claim(db, sub, unreported=True)) is not None:
                                warning = _reconcile_claim(db, sub, orphan)
                            view = _scan(db, sub, at, state=state, seen=in_window)
                            if view.pending and warning is None:
                                candidate, again = _claim(db, state, sub, view, invocation, hook_event,
                                                          drain_until, review_deadlines, at,
                                                          other_watches=len(active) + len(waiting) > 1 or audit_wait is not None)
                            elif view.retire and warning is None:
                                wake_plan.retire(db, ticket)
                    new_leases.discard(ticket)
                except sqlite3.OperationalError as exc:
                    if not write_busy(exc):
                        raise
                    # The transaction rolled back. Keep this subscription
                    # under watch and reselect from current facts on the next tick.
                    busy_sub = sub
                    planned_only = False
                    continue
                selected = candidate
                if again is not None:
                    retry_at = again if retry_at is None else min(retry_at, again)
                if selected is not None or warning is not None:
                    break
                if not view.wait and not view.pending:
                    holder.orderly_exit = True
                    lease.close()
                    del active[ticket]
            write_until = deadline if time.monotonic() < deadline else drain_until
            if warning is not None:
                return orderly_exit(_write_frame(stderr, warning, write_until))
            if selected is not None:
                outcome = _write_frame(stderr, selected.frame, write_until)
                saved = _record_delivery(state, selected, outcome,
                                         min(drain_until, time.monotonic() + REVIEW_WAIT_SECONDS))
                if saved and outcome is _WriteOutcome.RESELECT:
                    continue
                return orderly_exit(outcome)
            if not shared and time.monotonic() >= deadline:
                break
            if active or waiting or audit_wait is not None:
                pause = PROGRESS_POLL_SECONDS if planned_only and not waiting and not audit_wait else WATCH_POLL_SECONDS
                if retry_at is not None:
                    pause = min(pause, max(0, retry_at - time.monotonic()))
                tick_end = deadline if time.monotonic() < deadline else drain_until
                time.sleep(min(pause, max(0, tick_end - time.monotonic())))
    return 0


def _identity_hook(state, payload, service, deadline):
    target = _identity_target(payload, service)
    if target is None:
        return
    tool, session = target

    def save():
        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
            caller_sessions.save_pre_tool(db, tool, payload["tool_use_id"], session)

    retry_busy(deadline, save)


def _watch_hook(state, payload, stderr, service, deadline):
    invocation = str(uuid4())
    subscriptions = {}
    event = payload.get("hook_event_name")
    session = caller_sessions.claude_session_id(payload.get("session_id")) if service else None
    until = wake_plan._after(wake_plan.now(), WATCH_SECONDS)
    for parsed in hook_payload(payload, "watch", service) or ():
        sub = retry_busy(deadline, lambda: _verified(state, payload, "watch", parsed, shared=bool(session),
                                                     deadline=deadline, until=until))
        if sub is not None:
            invocation = parsed[2]["invocation_id"]
            subscriptions[sub["ticket"]] = sub
    handoff_tickets = set(subscriptions)
    audit_wait = None
    if session and event in {"PostToolUse", "Stop"}:
        def planned():
            with state.read() as db:
                return (wake_plan.subscriptions(db, session),
                        {sub["ticket"] for sub in wake_plan.subscriptions(db, session, awaiting_reply=True)})
        ready, pending = retry_busy(deadline, planned)
        for sub in ready:
            subscriptions.setdefault(sub["ticket"], sub)
        if pending and event == "Stop":
            def refresh_audit():
                ready, unconfirmed = planned()
                newly_published = [sub for sub in ready if sub["ticket"] in pending]
                pending.intersection_update(unconfirmed)
                return newly_published, bool(pending)
            audit_wait = refresh_audit
        catchup_deadline = min(deadline, time.monotonic() + CATCHUP_SECONDS)
        code = _catch_up(state, ready, stderr, event, catchup_deadline, foreground=False)
        if code is not None:
            return code
    return _watch(state, subscriptions.values(), invocation, stderr, event, shared=bool(session), deadline=deadline,
                  until=until, handoff_tickets=handoff_tickets, audit_wait=audit_wait)


def hook(state, mode, payload, stderr, *, stdout=None, service=None, deadline=None):
    if not isinstance(payload, dict):
        return 0
    if isinstance(state, ModeBState):
        from .modeb_claude import hook as modeb_hook

        window = {"watch": WATCH_SECONDS, "identity": IDENTITY_SECONDS,
                  "consume": CONSUME_SECONDS, "catchup": CATCHUP_SECONDS}[mode]
        deadline = deadline if deadline is not None else time.monotonic() + window
        return modeb_hook(state, mode, payload, stderr, stdout=stdout, service=service, deadline=deadline)
    if mode in {"catchup", "identity"}:
        identity_deadline = deadline if deadline is not None else time.monotonic() + IDENTITY_SECONDS
        try:
            if stdout is not None and (session := _sync_session(payload, mode, service)):
                catchup_deadline = min(identity_deadline, time.monotonic() + CATCHUP_SECONDS)

                def planned():
                    with state.read() as db:
                        return wake_plan.subscriptions(db, session)

                subscriptions = retry_busy(catchup_deadline, planned)
                _catch_up(state, subscriptions, stdout, payload["hook_event_name"], catchup_deadline, foreground=True)
        finally:
            if mode == "identity":
                # Keep the new call's proof even if catch-up on an older call fails.
                _identity_hook(state, payload, service, identity_deadline)
        return 0
    if mode == "watch":
        deadline = deadline if deadline is not None else time.monotonic() + WATCH_SECONDS
        try:
            return _watch_hook(state, payload, stderr, service, deadline)
        except NotificationBudgetError as exc:
            frame = json_line({"event": exc.code})
            if len(frame) <= CLAUDE_CEILING_BYTES:
                _write_frame(stderr, frame, deadline)
            return 0
    deadline = deadline if deadline is not None else time.monotonic() + CONSUME_SECONDS
    for parsed in hook_payload(payload, mode, service) or ():
        sub = retry_busy(deadline, lambda: _verified(state, payload, mode, parsed, deadline=deadline))
        if sub is None:
            continue
        tool, body, wake, _ = parsed
        invocation = wake["invocation_id"]
        with _watch_write(state, deadline) as db:
            for proof in wake.get("proofs", ()):
                key, revision = proof["event_key"], proof["event_revision"]
                row = events.event_row(db, sub["ticket"], key, revision)
                # The published tool response already authenticates this original terminal revision.
                if row is None:
                    continue
                item = json.loads(row["observed_json"])
                matches = events.matches_read(item, body, tool, allow_final_growth=sub.get("provider") == "codex")
                if not matches and item["event"] in {"completed", "failed"}:
                    # Older reminders can carry a superseded final-answer flag for this native terminal.
                    current = events.reminder_turn_fields(db, item, provider=sub.get("provider"),
                                                         include_configuration=False)
                    matches = events.matches_read({**item, **current}, body, tool)
                if matches:
                    events.consume(db, sub["ticket"], key, revision,
                                   {"source": "claude_hook", "invocation_id": invocation, "proof": proof["proof"],
                                    "session_id": sub["host_session"]})
    return 0
