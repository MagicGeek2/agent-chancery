"""Opt-in MCP receipt layouts and the exact JSON-RPC frame used by stdout."""

from dataclasses import dataclass
from hashlib import sha256
import json
import sqlite3
from typing import NamedTuple

from chancery.common import digest, dumps
from chancery.hosts import CLAUDE_CEILING_BYTES, CODEX_CEILING_BYTES
from chancery.hosts.events import REF_FIELDS, rpc_bodies
from chancery.state.modeb_store import ModeBError, ModeBState, Ref

COMPACT = "compact-v1"
MAX_INLINE_CHARS = 512
_ROWS = ("completed", "unknown", "pending", "tasks", "turns", "diagnostics")


def tool_frame(rpc, text, *, is_error=False):
    body = {"content": [{"type": "text", "text": text}], "isError": is_error}
    return (dumps({"jsonrpc": "2.0", "id": rpc, "result": body}) + "\n").encode("utf-8")


def claude_wakeups(body):
    if not isinstance(body, dict):
        return
    for item in rpc_bodies(body):
        wake = item.get("claude_wakeup")
        if isinstance(wake, dict):
            yield item, wake
    if isinstance(values := body.get("claude_wakeups"), list):
        for wake in values:
            if not isinstance(wake, dict):
                continue
            for item in rpc_bodies(body):
                if all(item.get(key) == wake.get(key) for key in REF_FIELDS):
                    yield item, wake
                    break


def hook_text(hook):
    blocks = hook.get("tool_response")
    if isinstance(blocks, dict) and not blocks.get("isError"):
        blocks = blocks.get("content")
    if (isinstance(blocks, list) and len(blocks) == 1 and isinstance(blocks[0], dict)
            and blocks[0].get("type") == "text" and isinstance(blocks[0].get("text"), str)):
        return blocks[0]["text"]
    return None


def matches_frame(rpc, hook, output):
    text = hook_text(hook)
    if text is None:
        return False
    frame = tool_frame(rpc, text)
    return len(frame) == output.get("frame_bytes") and sha256(frame).hexdigest() == output.get("wire_sha256")


def _copy_rows(body):
    # JSON round trips are unnecessary. Copy the envelope and its public
    # operation rows before changing layout; host evidence may keep the originals.
    return {key: ([item.copy() if isinstance(item, dict) else item for item in value]
                  if isinstance(value, list) and key in _ROWS else value) for key, value in body.items()}


def _compact(body):
    body = _copy_rows(body)
    receipts = {}
    for item in rpc_bodies(body):
        if isinstance(operation := item.get("operation"), dict):
            remaining = {key: val for key, val in operation.items() if key not in item or item[key] != val}
            if remaining:
                item["operation"] = remaining
            else:
                item.pop("operation")
        if isinstance(wake := item.pop("claude_wakeup", None), dict) and isinstance(wake.get("ticket"), str):
            key = wake["ticket"]
            if key not in receipts:
                receipts[key] = {**{field: item.get(field) for field in REF_FIELDS}, **wake}
            elif wake.get("proofs"):
                first = receipts[key]
                proofs = first.get("proofs", ())
                first["proofs"] = [*proofs, *(proof for proof in wake["proofs"] if proof not in proofs)]
    body["receipt_format"] = COMPACT
    if receipts:
        body["claude_wakeups"] = list(receipts.values())
    return body


class _Inline(NamedTuple):
    row: dict
    arguments: dict
    page: dict | None


def _legacy_page(state, item, limit):
    from chancery.tasks.reads import _answer
    from chancery.tasks.records import answer_is_final, saved_answer_projection, stored_answer_attribution, turn_row

    provider = item.get("provider")
    if provider not in ("codex", "kimi", "dsh", "agy"):
        return None
    with state.read() as db:
        turn = turn_row(db, item["operation_id"], provider)
        if (turn is None or turn["turn_id"] != item["turn_id"] or turn["task_id"] != item["task_id"]
                or not 0 < turn["answer_characters"] <= limit):
            return None
        outcome = json.loads(turn["outcome_json"])
        text = _answer(db, turn, 0, limit, provider)
        sha = turn["answer_sha256"]
        if (len(text) != turn["answer_characters"] or digest(text) != sha
                or saved_answer_projection(db, provider, turn, outcome) is not None):
            return None
        attribution = stored_answer_attribution(db, provider, turn, outcome, nonblank=bool(text.strip()))
        if answer_is_final(provider, turn["terminal_kind"], outcome, len(text), attribution):
            return {"turn_id": turn["turn_id"], "snapshot_sha256": sha, "text": text, "final": True, "eof": True}
    return None


@dataclass(frozen=True)
class ReceiptOptions:
    receipt_format: str | None = None
    inline_answer_chars: int = 0

    @classmethod
    def read(cls, settings, params=None):
        params = params or {}
        form = params.get("receipt_format", settings.get("receipt_format"))
        chars = params.get("inline_answer_chars", settings.get("inline_answer_chars", 0))
        if form not in (None, "legacy", COMPACT) or type(chars) is not int or not 0 <= chars <= MAX_INLINE_CHARS:
            raise ValueError("Invalid MCP receipt options")
        return cls(COMPACT if form == COMPACT else None, chars)

    def apply(self, state, call, body, *, max_frame_bytes=None):
        tool = call.tool
        receipt = tool in ("dispatch", "followup", "respond", "status", "wait")
        if not receipt or not (self.receipt_format or self.inline_answer_chars):
            return body
        if tool in ("dispatch", "followup", "respond") and not body.get("operation_id"):
            return body
        host = "codex" if call.host_client() == "codex-mcp-client" else call.caller.family
        host_limit = {"codex": CODEX_CEILING_BYTES, "claude": CLAUDE_CEILING_BYTES}.get(host)
        ceiling = min((limit for limit in (host_limit, max_frame_bytes) if limit is not None), default=None)

        def fits(candidate):
            return ceiling is None or len(tool_frame(call.rpc_id, dumps(candidate))) <= ceiling

        if self.receipt_format == COMPACT:
            candidate = _compact(body)
            if fits(candidate):
                body = candidate
        if not self.inline_answer_chars or not fits(body):
            return body

        # Inline answer availability is independent of the compact layout.
        # An opted-in read does one bounded answer page read per completed ref.
        body = _copy_rows(body)
        for item in self._answers(state, call, body):
            if item.page is not None:
                item.row["inline_answer"] = item.page
                if fits(body):
                    continue
                item.row.pop("inline_answer")
            item.row["answer_read"] = {"tool": "result", "arguments": item.arguments}
            if not fits(body):
                item.row.pop("answer_read")
        return body

    def _answers(self, state, call, body):
        seen = set()
        for item in rpc_bodies(body):
            values = [item.get(key) for key in REF_FIELDS]
            if not all(isinstance(value, str) and value for value in values):
                continue
            task_id, operation_id, turn_id = values
            if operation_id in seen or not (item.get("prompt_terminal") is True or item.get("final") is True):
                continue
            seen.add(operation_id)
            args = {"task_id": task_id, "turn_id": turn_id, "section": "answer"}
            page = None
            if item.get("final") is True:
                try:
                    if isinstance(state, ModeBState):
                        saved = state.read_answer_page(Ref(task_id, operation_id, turn_id, item["provider"]),
                                                       limit=self.inline_answer_chars)
                        page = {"turn_id": saved.ref.turn_id, "snapshot_sha256": saved.snapshot_sha256,
                                "text": saved.text, "final": saved.final, "eof": saved.eof}
                    else:
                        page = _legacy_page(state, item, self.inline_answer_chars)
                except (ModeBError, KeyError, ValueError, OSError, sqlite3.Error) as exc:
                    call.record_error("inline_answer", "answer_read_unavailable", type(exc).__name__)
            if page and not (page.get("final") is True and page.get("eof") is True
                             and page.get("turn_id") == turn_id and page.get("snapshot_sha256")
                             and isinstance(page.get("text"), str) and len(page["text"]) <= self.inline_answer_chars):
                page = None
            yield _Inline(item, args, page)
