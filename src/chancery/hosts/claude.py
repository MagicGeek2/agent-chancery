"""Claude hook receipts and one-time delivery of each original event revision."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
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
from chancery.permissions.projection import latest_frontier, public_request, public_review
from chancery.state import _flock_try
from chancery.state.journal import projected_tail_matches
from . import CLAUDE_CEILING_BYTES, READ_WRITE_TIMEOUT, write_busy
from . import events, wake_plan

HOOK_TIMEOUT_SECONDS = 7200
WATCH_SECONDS = HOOK_TIMEOUT_SECONDS - 10
WATCH_POLL_SECONDS = .10
PROGRESS_POLL_SECONDS = .5
REVIEW_WAIT_SECONDS = .30
REVIEW_POLL_SECONDS = .05
TOOLS = {
    "watch": events.ARM_TOOLS,
    "consume": events.READ_TOOLS,
}
HINTS = {
    "needs_interaction": "用 status 读取该请求和允许的答复，确认用户授权后再操作。",
    "completed": "用 result 按原 turn_id 读取答案。",
    "observation_ended": "用 wait 读原操作的 observation_end_basis。不要盲目重发。",
    "progress": "用 status 读取原操作的最新状态。",
    "stuck": "用 status 或 wait 核对原操作是否仍在运行。",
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
        "PreToolUse": [{"matcher": prefix + ".+$", "hooks": [definition("identity")]}],
        "PostToolUse": [
            {"matcher": prefix + "(status|wait|result)$", "hooks": [definition("consume")]},
            {"hooks": [definition("watch", HOOK_TIMEOUT_SECONDS)]},
        ],
        "Stop": [{"hooks": [definition("watch", HOOK_TIMEOUT_SECONDS)]}],
    }}


def _receipt(call, sub, body, *, arm=False, proofs=None):
    result = {"ticket": sub["ticket"], "invocation_id": call.invocation_id, "state": "registered",
              "reason": "observe_original" if arm else "read_delivered_with_hook_proof",
              "fallback": "wait", "arm": arm, **events.ref(body)}
    if proofs:
        result["proofs"] = proofs
    return result


def decorate(state, call, body):
    if call.tool in events.READ_TOOLS:
        _decorate_read(state, call, body)
    elif call.tool in events.ARM_TOOLS:
        with state.write() as db:
            for item in events.rpc_bodies(body):
                if item.get("operation_id") and item.get("task_id"):
                    _decorate_arm(db, call, item)
    return body


def _subscription(db, body):
    table = "codex_host_subscription" if body.get("provider") == "codex" else "host_subscription"
    row = db.execute(f"SELECT * FROM {table} WHERE host='claude' AND operation_id=?", (body["operation_id"],)).fetchone()
    return row if row is None or table == "host_subscription" else dict(row) | {"provider": "codex"}


def _decorate_read(state, call, body):
    proven = []
    with state.read() as db:
        for item in events.rpc_bodies(body):
            if not item.get("operation_id") or not item.get("task_id"):
                continue
            sub = _subscription(db, item)
            if sub is None or not sub["host_session"]:
                continue
            matching = [(key, rev, event) for key, rev, event in events.candidates(db, sub)
                        if events.matches_read(event, item, call.tool)]
            if matching:
                proven.append((sub, item, matching))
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
    if body.get("replayed"):
        return
    sub = _subscription(db, body)
    if sub is None:
        if call.tool == "respond":
            return
        call.ensure_durable(db)
        ticket = str(uuid4())
        table = "codex_host_subscription" if body.get("provider") == "codex" else "host_subscription"
        db.execute(f"INSERT INTO {table} VALUES(?, 'claude', NULL, ?, ?, ?, ?)",
                   (ticket, call.invocation_id, body["task_id"], body["operation_id"],
                    dumps({"tool": call.tool, "tool_use_id": call.host_meta("claudecode/toolUseId"),
                           "connection_id": call.log.connection_id})))
        sub = _subscription(db, body)
    call.ensure_durable(db)
    body["claude_wakeup"] = _receipt(call, sub, body, arm=True)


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


def hook_payload(hook, mode, service=None):
    if not isinstance(hook, dict) or hook.get("hook_event_name") != "PostToolUse":
        return None
    tool = _mcp_tool(hook, service)
    session = hook.get("session_id")
    if tool not in TOOLS[mode] or not _has_tool_use_id(hook) or not isinstance(session, str) or not 0 < len(session) <= 1024:
        return None
    blocks = hook.get("tool_response")
    if isinstance(blocks, dict) and not blocks.get("isError"):
        blocks = blocks.get("content")
    if not isinstance(blocks, list) or len(blocks) != 1 or not isinstance(blocks[0], dict):
        return None
    if blocks[0].get("type") != "text":
        return None
    try:
        body = json.loads(blocks[0].get("text"))
        sha = fingerprint(body)
        values = [(tool, item, wake, sha) for item in events.rpc_bodies(body)
                  if isinstance(wake := item.get("claude_wakeup"), dict)
                  and isinstance(wake.get("ticket"), str) and isinstance(wake.get("invocation_id"), str)]
        if mode == "consume" or len(values) == 1:
            return values
    except (ValueError, TypeError, AttributeError, UnicodeError, RecursionError):
        return None


def _verified(state, hook, mode, parsed, *, shared=False):
    tool, body, wake, sha = parsed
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
                break
        if time.monotonic() >= deadline:
            return None
        time.sleep(.02)
    with state.write() as db:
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
                wake_plan.register(db, bound, arm_sequence=row["published_seq"] if shared else None,
                                   watch_seconds=WATCH_SECONDS)
            return bound
    return None


@contextmanager
def _watch_lock(state, ticket):
    fd = os.open(state.root / "locks" / f"host-{ticket}.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        yield _flock_try(fd)
    finally:
        os.close(fd)


def _frame(item):
    """Return the UTF-8 line and any size-based fallback reason."""
    event = item["event"]
    public = {"event": event, "ref": events.ref(item), "hint": HINTS[event]}
    if reason := item.get("reason"):
        public["reason"] = reason
        if reason == "error":
            public["hint"] = "用 status 或 wait 查阅原操作的出错原因。"
    if label := item.get("label"):
        public["label"] = label
    if event == "progress":
        public["progress"] = item["progress"]
    if event == "stuck":
        public["quiet_phase"] = item["quiet_phase"]
    if request := item.get("request_id"):
        public["ref"]["request_id"] = request
    if event == "observation_ended":
        public["observation_end_basis"] = item["observation_end_basis"]
    if event == "completed":
        public.update({key: item[key] for key in ("state", "prompt_terminal", "terminal_kind", "stop_reason", "final")})
    public.update({key: item[key] for key in ("kind", "blocking", "native_start_evidence") if key in item})
    permission = item.get("permission") or {}
    reason = None
    if CLAUDE_CEILING_BYTES is not None and (permission.get("permission_review") or {}).get("status") == "ready":
        with_permission = (dumps({**public, "permission": permission,
                                  "hint": "确认用户授权后，用 respond_args 和原 option_id 直接答复。"}) + "\n").encode("utf-8")
        if len(with_permission) <= CLAUDE_CEILING_BYTES:
            return with_permission, None
        reason = "frame_too_large"
    frame = (dumps(public) + "\n").encode("utf-8")
    if CLAUDE_CEILING_BYTES is not None and len(frame) > CLAUDE_CEILING_BYTES:
        frame = (dumps({key: public[key] for key in ("event", "ref", "hint")}) + "\n").encode("utf-8")
        reason = "frame_too_large"
    return frame, reason


def _permission_for_delivery(db, store, item, revision):
    request = db.execute("""
        SELECT i.*, t.consumed_seq, t.head_json
        FROM interaction i JOIN task t USING(task_id)
        WHERE i.request_id=? AND i.task_id=? AND i.operation_id=? AND i.turn_id=? AND i.state='pending'
          AND t.active_operation_id=i.operation_id
        """, (item["request_id"], item["task_id"], item["operation_id"], item["turn_id"])).fetchone()
    if request is None or str(request["generation"]) != revision:
        return None, {"review_generation": None, "review_status": None,
                      "fallback_reason": "request_binding_unverified"}
    facts = json.loads(request["review_json"])
    evidence = {"review_generation": facts.get("review_generation"),
                "review_status": (facts.get("permission_review") or {}).get("status")}
    if facts["kind"] != "permission":
        reason = "question"
    elif CLAUDE_CEILING_BYTES is None:
        reason = "permission_inline_disabled"
    elif (review := public_review(None, facts, request["generation"])) is None:
        reason = "review_unpublished"
    elif review["status"] != "ready":
        reason = review["status"]
    elif review["latest_native_frontier"] != latest_frontier(db, request, facts):
        reason = "review_frontier_mismatch"
    elif not projected_tail_matches(db, store, request):
        reason = "journal_tail_unverified"
    else:
        return public_request(request, facts, review), evidence
    return None, {**evidence, "fallback_reason": reason}


class _WriteOutcome(Enum):
    COMPLETE = auto()
    FAILED = auto()
    RESELECT = auto()


def _write_frame(stderr, frame, deadline):
    try:
        fd = stderr.fileno()
        poll = select.poll()
        poll.register(fd, select.POLLOUT)
        # Wait explicitly on a full blocking pipe before attempting the first write.
        blocked = os.get_blocking(fd) and not poll.poll(0)
        remaining = memoryview(frame)
        while remaining:
            if blocked:
                budget = deadline - time.monotonic()
                if budget <= 0:
                    return _WriteOutcome.FAILED
                if not poll.poll(max(1, int(budget * 1000))):
                    continue
                if len(remaining) == len(frame):
                    return _WriteOutcome.RESELECT
                # The prefix is already in the pipe, so continue writing the same line.
                blocked = False
            if time.monotonic() >= deadline:
                return _WriteOutcome.FAILED
            try:
                count = os.write(fd, remaining)
            except BlockingIOError:
                blocked = True
                continue
            if count == 0:
                return _WriteOutcome.FAILED
            remaining = remaining[count:]
        return _WriteOutcome.COMPLETE
    except (OSError, ValueError):
        return _WriteOutcome.FAILED


TERMINAL_EVENTS = {"completed", "observation_ended"}


def _reason(item):
    event = item["event"]
    if event == "needs_interaction":
        return "question" if item.get("kind") == "question" else "approval"
    if event in TERMINAL_EVENTS:
        if item["state"] == "failed" or item.get("terminal_kind") == "native_rpc_error":
            return "error"
        if item["state"] in {"cancelled", "interrupted", "closed"}:
            return item["state"]
        return "completion" if event == "completed" else "observation_ended"
    return event


@dataclass
class _WatchView:
    pending: list
    wait: bool
    plan: sqlite3.Row | None = None
    task: sqlite3.Row | None = None
    interval: int | None = None
    retire: bool = False


def _scan(db, sub, at):
    plan = wake_plan.open_plan(db, sub)
    if plan is not None and plan["closed_at"] is not None:
        return _WatchView([], False)
    expired = plan is not None and wake_plan.expired(plan, at)
    current = list(events.candidates(db, sub, include_observed_at=expired))
    task = None
    interval = None
    retire = False
    if plan is None:
        wait = not current
        if current:
            task = wake_plan.task_for(db, sub)
    else:
        task = wake_plan.task_for(db, sub)
        if task is not None:
            interval = wake_plan.interval(task)
        if expired:
            # A terminal can land between wakeups, before this subscription's
            # window ends. Use its recorded arrival time when the next hook
            # runs after the window has elapsed.
            current = [(key, revision, item) for key, revision, item in current
                       if item["event"] in TERMINAL_EVENTS and item.get("observed_at")
                       and item["observed_at"] < plan["watch_until"]]
        active_operation = task is not None and task["active_operation_id"] == sub["operation_id"]
        wait = (not expired and active_operation
                and not any(item["event"] in TERMINAL_EVENTS for _, _, item in current))
        retire = not wait and (not expired or not active_operation or interval is None or bool(current))
        if wait and interval is not None and not any(item.get("blocking", True) for _, _, item in current):
            current.extend(wake_plan.live_events(db, plan, task, at))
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
    previous_due: str | None = None
    rehang_pending: bool = False
    retired: bool = False

    def release(self, db):
        # A complete frame has one claim. A failed or reselected attempt hands it back.
        ticket = self.subscription["ticket"]
        released = db.execute(f"UPDATE {self.table} SET delivery_claim_json=NULL "
                              "WHERE ticket=? AND event_key=? AND event_revision=? AND delivery_claim_json=?",
                              (ticket, self.key, self.revision, self.claim)).rowcount
        if released and self.previous_due is not None:
            db.execute("UPDATE v025_wake_plan SET progress_due_at=? WHERE ticket=?", (self.previous_due, ticket))
        if released and self.rehang_pending:
            wake_plan.set_rehang_pending(db, self.subscription, False)
        if released and self.retired:
            db.execute("UPDATE v025_wake_plan SET closed_at=NULL WHERE ticket=?", (ticket,))


def _claim(db, state, sub, view, invocation, hook_event, deadline, review_deadlines, at):
    ticket = sub["ticket"]
    retry_at = None
    startup = json.loads(view.task["startup_json"]) if view.task is not None else {}
    prepared = []
    for key, revision, item in view.pending:
        notice_reason = _reason(item)
        item = {**item, "reason": QUIET_REASONS[item["quiet_phase"]] if notice_reason == "stuck" else notice_reason}
        item.pop("observed_at", None)
        if isinstance(label := startup.get("label"), str) and 0 < len(label) <= 40:
            item["label"] = label
        prepared.append((key, revision, item))
    events.save(db, ticket, prepared)
    table = events.event_table(db, ticket)
    for key, revision, item in prepared:
        evidence = {}
        if item["event"] == "needs_interaction":
            if sub.get("provider") == "codex":
                permission, evidence = None, {"fallback_reason": "codex_request_reference"}
            elif view.interval is not None:
                permission, evidence = None, {"fallback_reason": "progress_watch_request_reference"}
            else:
                permission, evidence = _permission_for_delivery(db, state.store, item, revision)
            if evidence.get("fallback_reason") == "review_unpublished":
                current = time.monotonic()
                until = review_deadlines.setdefault((ticket, key, revision),
                    min(current + REVIEW_WAIT_SECONDS, deadline - WATCH_POLL_SECONDS))
                if current < until:
                    again = min(until, current + REVIEW_POLL_SECONDS)
                    retry_at = again if retry_at is None else min(retry_at, again)
                    continue
                evidence["fallback_reason"] = "review_unpublished_timeout"
            if permission is not None:
                item = {**item, "permission": permission}
        frame, fallback = _frame(item)
        if fallback:
            evidence["fallback_reason"] = fallback
        claim = dumps({"source": "hook_watch", "invocation_id": invocation, "hook_event": hook_event,
                       "session_id": sub["host_session"], "claimed_at": utc_now(),
                       "reason": _reason(item), **evidence})
        db.execute(f"UPDATE {table} SET delivery_claim_json=? WHERE ticket=? AND event_key=? AND event_revision=?",
                   (claim, ticket, key, revision))
        result = _Claim(table, sub, key, revision, claim, frame)
        if view.plan is not None and item["event"] == "progress":
            result.previous_due = view.plan["progress_due_at"]
            wake_plan.advance(db, ticket, view.interval, at)
        if view.plan is not None and key in {"progress", "stuck"} and not view.plan["watch_rehang_pending"]:
            # The next watcher can consume this only after we release the ticket lock.
            wake_plan.set_rehang_pending(db, sub, True)
            result.rehang_pending = True
        if view.plan is not None and item["event"] in TERMINAL_EVENTS:
            result.retired = True
            wake_plan.retire(db, ticket)
        return result, retry_at
    return None, retry_at


def _watch(state, subscriptions, invocation, stderr, hook_event, *, shared=False):
    with ExitStack() as locks:
        deadline = time.monotonic() + WATCH_SECONDS
        active = {}
        for sub in subscriptions:
            lease = locks.enter_context(ExitStack())
            if lease.enter_context(_watch_lock(state, sub["ticket"])):
                active[sub["ticket"]] = sub, lease
            else:
                lease.close()
        if shared and active:
            at = wake_plan.now()
            with state.read() as db:
                renewing = [sub for sub, _ in active.values() if wake_plan.needs_renewal(db, sub, at)]
            if renewing:
                with state.write() as db:
                    for sub in renewing:
                        wake_plan.renew(db, sub, at, WATCH_SECONDS)
        review_deadlines = {}
        while active and time.monotonic() < deadline:
            at = wake_plan.now()
            retry_at = None
            planned_only = True
            selected = None
            for ticket, (sub, lease) in active.copy().items():
                with state.read() as db:
                    view = _scan(db, sub, at)
                planned_only &= view.interval is not None
                if view.pending or view.retire:
                    with state.write() as db:
                        view = _scan(db, sub, at)
                        if view.pending:
                            selected, again = _claim(db, state, sub, view, invocation, hook_event,
                                                     deadline, review_deadlines, at)
                            if again is not None:
                                retry_at = again if retry_at is None else min(retry_at, again)
                        elif view.retire:
                            wake_plan.retire(db, ticket)
                if selected is not None:
                    break
                if not view.wait and not view.pending:
                    lease.close()
                    del active[ticket]
            if selected is not None:
                outcome = _WriteOutcome.FAILED
                try:
                    outcome = _write_frame(stderr, selected.frame, deadline)
                finally:
                    if outcome is not _WriteOutcome.COMPLETE:
                        with state.write() as db:
                            selected.release(db)
                if outcome is _WriteOutcome.RESELECT:
                    continue
                return 2 if outcome is _WriteOutcome.COMPLETE else 0
            if active:
                pause = PROGRESS_POLL_SECONDS if planned_only else WATCH_POLL_SECONDS
                if retry_at is not None:
                    pause = min(pause, max(0, retry_at - time.monotonic()))
                time.sleep(min(pause, max(0, deadline - time.monotonic())))
    return 0


def _identity_hook(state, payload, service):
    if payload.get("hook_event_name") != "PreToolUse" or not service or not _has_tool_use_id(payload):
        return
    tool = _mcp_tool(payload, service)
    session = caller_sessions.claude_session_id(payload.get("session_id"))
    if tool and session:
        with state.write(timeout=READ_WRITE_TIMEOUT) as db:
            caller_sessions.save_pre_tool(db, tool, payload["tool_use_id"], session)


def _watch_hook(state, payload, stderr, service):
    invocation = str(uuid4())
    subscriptions = {}
    event = payload.get("hook_event_name")
    session = caller_sessions.claude_session_id(payload.get("session_id")) if service else None
    for parsed in hook_payload(payload, "watch", service) or ():
        if (sub := _verified(state, payload, "watch", parsed, shared=bool(session))) is not None:
            invocation = parsed[2]["invocation_id"]
            subscriptions[sub["ticket"]] = sub
    if session and event in {"PostToolUse", "Stop"}:
        with state.read() as db:
            for sub in wake_plan.subscriptions(db, session):
                subscriptions.setdefault(sub["ticket"], sub)
    return _watch(state, subscriptions.values(), invocation, stderr, event, shared=bool(session))


def hook(state, mode, payload, stderr, *, service=None):
    if not isinstance(payload, dict):
        return 0
    if mode == "identity":
        _identity_hook(state, payload, service)
        return 0
    if mode == "watch":
        return _watch_hook(state, payload, stderr, service)
    for parsed in hook_payload(payload, mode, service) or ():
        if (sub := _verified(state, payload, mode, parsed)) is None:
            continue
        tool, body, wake, _ = parsed
        invocation = wake["invocation_id"]
        with state.write() as db:
            for proof in wake.get("proofs", ()):
                key, revision = proof["event_key"], proof["event_revision"]
                row = events.event_row(db, sub["ticket"], key, revision)
                # The published tool response already authenticates this original terminal revision.
                if row is not None and events.matches_read(json.loads(row["observed_json"]), body, tool,
                                                           allow_final_growth=sub.get("provider") == "codex"):
                    events.consume(db, sub["ticket"], key, revision,
                                   {"source": "claude_hook", "invocation_id": invocation, "proof": proof["proof"],
                                    "session_id": sub["host_session"]})
    return 0
