"""Claude hook receipts and one-time delivery of each original event revision."""

from contextlib import contextmanager
from enum import Enum, auto
import json
import os
import select
import sqlite3
import time
from uuid import uuid4

from chancery.common import dumps, fingerprint, utc_now
from chancery.permissions.projection import latest_frontier, public_request, public_review
from chancery.state import _flock_try
from chancery.state.journal import projected_tail_matches
from . import CLAUDE_CEILING_BYTES, READ_WRITE_TIMEOUT, write_busy
from . import events

WATCH_SECONDS = 3590
WATCH_POLL_SECONDS = .10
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
}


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


def hook_payload(hook, mode):
    if not isinstance(hook, dict) or hook.get("hook_event_name") != "PostToolUse":
        return None
    tool_name = hook.get("tool_name")
    if not isinstance(tool_name, str) or not tool_name.startswith("mcp__"):
        return None
    # The known tool names contain no "__", while the service name may contain it.
    service, _, tool = tool_name.removeprefix("mcp__").rpartition("__")
    if not service or tool not in TOOLS[mode]:
        return None
    if not all(isinstance(hook.get(k), str) and 0 < len(hook[k]) <= 1024 for k in ("tool_use_id", "session_id")):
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


def _verified(state, hook, mode, parsed):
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
                return dict(sub) | {"host_session": hook["session_id"]}
        if sub["host_session"] == hook["session_id"]:
            return dict(sub)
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
    public = {"event": item["event"], "ref": events.ref(item), "hint": HINTS[item["event"]]}
    if request := item.get("request_id"):
        public["ref"]["request_id"] = request
    if item["event"] == "observation_ended":
        public["observation_end_basis"] = item["observation_end_basis"]
    if item["event"] == "completed":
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


def _watch(state, subscription, invocation, stderr):
    ticket = subscription["ticket"]
    with _watch_lock(state, ticket) as locked:
        if not locked:
            return 0
        deadline = time.monotonic() + WATCH_SECONDS
        review_deadlines = {}
        while time.monotonic() < deadline:
            retry_at = None
            with state.read() as db:
                any_event = next(events.candidates(db, subscription), None) is not None
            if any_event:
                frame = None
                with state.write() as db:
                    current = list(events.candidates(db, subscription))
                    events.save(db, ticket, current)
                    table = events.event_table(db, ticket)
                    review_deadlines = {(key, rev): review_deadlines[key, rev]
                                        for key, rev, _ in current if (key, rev) in review_deadlines}
                    # The call and session are immutable after the binding above.
                    for key, revision, item in current:
                        row = events.event_row(db, ticket, key, revision)
                        if row["delivery_claim_json"] is not None or row["consumption_json"] is not None:
                            continue
                        evidence = {}
                        if item["event"] == "needs_interaction":
                            if subscription.get("provider") == "codex":
                                permission, evidence = None, {"fallback_reason": "codex_request_reference"}
                            else:
                                permission, evidence = _permission_for_delivery(db, state.store, item, revision)
                            if evidence.get("fallback_reason") == "review_unpublished":
                                now = time.monotonic()
                                # Leave time to write a reference before the watch itself expires.
                                until = review_deadlines.setdefault(
                                    (key, revision), min(now + REVIEW_WAIT_SECONDS, deadline - WATCH_POLL_SECONDS))
                                if now < until:
                                    again = min(until, now + REVIEW_POLL_SECONDS)
                                    retry_at = again if retry_at is None else min(retry_at, again)
                                    continue
                                evidence["fallback_reason"] = "review_unpublished_timeout"
                            if permission is not None:
                                item = {**item, "permission": permission}
                        frame, fallback = _frame(item)
                        if fallback:
                            evidence["fallback_reason"] = fallback
                        claim = dumps({"source": "hook_watch", "invocation_id": invocation,
                                       "session_id": subscription["host_session"], "claimed_at": utc_now(), **evidence})
                        db.execute(f"UPDATE {table} SET delivery_claim_json=? "
                                   "WHERE ticket=? AND event_key=? AND event_revision=?",
                                   (claim, ticket, key, revision))
                        break
                if frame is not None:
                    outcome = _WriteOutcome.FAILED
                    try:
                        outcome = _write_frame(stderr, frame, deadline)
                    finally:
                        if outcome is not _WriteOutcome.COMPLETE:
                            # Bytes already written cannot be recalled. Release only this attempt's claim.
                            with state.write() as db:
                                db.execute(f"UPDATE {table} SET delivery_claim_json=NULL "
                                           "WHERE ticket=? AND event_key=? AND event_revision=? AND delivery_claim_json=?",
                                           (ticket, key, revision, claim))
                    if outcome is _WriteOutcome.RESELECT:
                        continue
                    return 2 if outcome is _WriteOutcome.COMPLETE else 0
                if current and retry_at is None:
                    return 0
            time.sleep(WATCH_POLL_SECONDS if retry_at is None else max(0, retry_at - time.monotonic()))
    return 0


def hook(state, mode, payload, stderr):
    for parsed in hook_payload(payload, mode) or ():
        if (sub := _verified(state, payload, mode, parsed)) is None:
            continue
        tool, body, wake, _ = parsed
        invocation = wake["invocation_id"]
        if mode == "watch":
            return _watch(state, sub, invocation, stderr)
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
