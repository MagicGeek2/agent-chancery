"""Read the public portion of a single original turn."""

from contextlib import ExitStack
from copy import deepcopy
from dataclasses import asdict, dataclass
from hashlib import sha256
import errno
import json
import os
from pathlib import Path
import re
import stat
import zlib

from chancery.common import ToolError, dumps
from chancery.hosts.render import progress_summary
from chancery.permissions.source import no_duplicate_json
from chancery.text import commentary_excerpt, contains_credentials, plan_steps

from . import _open_private
from .codex_payload import decode_payload
from .journal import JournalCorrupt, Member, validate_segment


def _codex_entries(db, turn):
    from chancery.tasks import codex_evidence

    project = getattr(codex_evidence, "codex_transcript", None)
    if project is not None:
        yield from project(db, turn)
        return
    rows = db.execute("""
        SELECT * FROM codex_evidence WHERE task_id=? AND operation_id=? AND turn_id=? AND kind='native_record'
        ORDER BY event_id
    """, (turn["task_id"], turn["operation_id"], turn["turn_id"]))
    for row in rows:
        payload = decode_payload(db, row)
        if payload is None:
            raise JournalCorrupt("Original Codex evidence failed verification")
        raw = json.loads(payload)
        frame = raw.get("frame", {})
        params = frame.get("params") or {}
        if (raw.get("direction") != "in" or not isinstance(params, dict)
                or turn["native_turn_id"] is None or params.get("turnId") != turn["native_turn_id"]
                or params.get("threadId") != turn["thread_id"]):
            continue
        item = params.get("item") or {}
        if not isinstance(item, dict):
            continue
        if (frame.get("method") == "item/completed" and item.get("type") == "agentMessage"
                and item.get("phase") == "commentary" and (excerpt := commentary_excerpt(item.get("text")))):
            yield {"kind": "commentary", "text": excerpt, "event_id": row["event_id"]}
        elif frame.get("method") == "turn/plan/updated" and isinstance(params.get("plan"), list):
            yield {"kind": "plan", "steps": len(params["plan"]), "event_id": row["event_id"]}
        elif frame.get("method") in {"item/started", "item/completed"} and item.get("type") in {
            "commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall", "webSearch",
        }:
            yield {"kind": "tool", "tool_kind": item["type"],
                   "state": "finished" if frame["method"] == "item/completed" else "started",
                   "event_id": row["event_id"]}


def _acp_entries(db, store, turn):
    rows = db.execute("""
        SELECT m.*,n.seq,n.member_ordinal FROM native_event n
        JOIN native_member m ON m.task_id=n.task_id AND m.first_seq=n.member_first_seq
        WHERE n.task_id=? AND n.operation_id=? AND n.turn_id=? AND n.connection_id=?
          AND n.direction='in' AND n.disposition IN (
            'tool_call_update','answer_update','untagged_answer_after_cancelled_prompt','plan_update')
        ORDER BY n.seq
    """, (turn["task_id"], turn["operation_id"], turn["turn_id"], turn["connection_id"]))
    with ExitStack() as stack:
        files = {}
        current, records = None, []
        for row in rows:
            cursor = row["first_seq"], row["file_rel"]
            if current != cursor:
                member = Member(*(row[name] for name in (
                    "task_id", "first_seq", "file_rel", "byte_offset", "byte_length", "sha256", "record_count",
                )))
                validate_segment(turn["task_id"], member.file_rel)
                if member.file_rel not in files:
                    fd = _open_private(store / member.file_rel, os.O_RDONLY)
                    stack.callback(os.close, fd)
                    files[member.file_rel] = fd
                records = member.read_records(files[member.file_rel])
                current = cursor
            record = records[row["member_ordinal"]]
            if (record["seq"] != row["seq"] or record["direction"] != "in"
                    or any(record[key] != turn[key] for key in ("turn_id", "operation_id", "connection_id"))):
                raise JournalCorrupt("Transcript record belongs to another turn")
            message = json.loads(record["raw"])
            update = (message.get("params") or {}).get("update", {})
            if message.get("method") != "session/update":
                continue
            kind = update.get("sessionUpdate")
            if kind == "agent_message_chunk":
                yield {"kind": "agent_text", "text": update["content"]["text"]}
                continue
            if kind == "plan":
                steps = [{"step": entry.get("content"), "status": entry.get("status")} for entry in update["entries"]
                         if isinstance(entry, dict)]
                if plan := progress_summary({"plan": steps}).get("plan"):
                    yield {"kind": "plan", "steps": plan, "seq": record["seq"]}
                continue
            if kind not in {"tool_call", "tool_call_update"}:
                continue
            status = update.get("status")
            public = {"kind": "tool", "state": status if status in ("pending","in_progress","completed","failed") else "unknown",
                      "seq": record["seq"]}
            if update.get("kind") == "execute" or update.get("name") in ("run_command", "Bash"):
                public["title"] = "Command"
            elif title := commentary_excerpt(update.get("title")):
                public["title"] = title
            yield public


def transcript(db, store, task, turn):
    from chancery.tasks.records import answer_attribution, saved_answer_projection, stored_answer_attribution

    if turn is None:
        raise ToolError("turn_not_found", "Select a persisted original turn", task_id=task["task_id"])
    codex = task["provider"] == "codex"
    try:
        entries = list(_codex_entries(db, turn) if codex else _acp_entries(db, store, turn))
    except (OSError, ValueError, IndexError, JournalCorrupt) as exc:
        raise ToolError("source_unavailable", "The original turn transcript could not be verified",
                        task_id=task["task_id"], turn_id=turn["turn_id"]) from exc
    outcome = json.loads(turn["outcome_json"])
    projected = saved_answer_projection(db, task["provider"], turn, outcome)
    if projected is not None:
        outcome, answer = projected
        attribution = answer_attribution(task["provider"], outcome, turn["terminal_kind"], len(answer))
    else:
        table = "codex_answer_chunk" if codex else "answer_chunk"
        answer = "".join(row[0] for row in db.execute(f"SELECT body FROM {table} WHERE turn_id=? ORDER BY from_char",
                                                    (turn["turn_id"],)))
        attribution = stored_answer_attribution(db, task["provider"], turn, outcome)
    if answer and (codex or not any(entry["kind"] == "agent_text" for entry in entries)):
        entries.append({"kind": "agent_text", "text": answer})
    return {"turn_id": turn["turn_id"], "answer_attribution": attribution, "entries": entries}


_MAX_ENTRIES = 64
_KEEP_HEAD = 8
_SUMMARY_BYTES = 16 * 1024
_SOURCE_BYTES = 4 * 1024 * 1024
_SOURCE_HEADER_BYTES = 64 * 1024
_SHA = re.compile(r"[0-9a-f]{64}")
_TOOL_LABELS = {
    "commandExecution": "Command", "fileChange": "File change",
    "mcpToolCall": "MCP tool", "dynamicToolCall": "Tool", "webSearch": "Web search",
    "imageGeneration": "Image generation", "imageView": "Image view",
    "collabAgentToolCall": "Agent tool",
}
_TOOL_STATES = {
    "inProgress": "in_progress", "in_progress": "in_progress", "pending": "pending",
    "completed": "completed", "failed": "failed", "declined": "declined",
}
_TOOL_END = {"completed", "failed", "declined"}


def _obj(value):
    return value if isinstance(value, dict) else {}


def _excerpt(value):
    excerpt = commentary_excerpt(value)
    if excerpt is not None:
        return excerpt.encode("utf-8", "replace").decode("utf-8")[:160]
    return None


def _public_id(value):
    if type(value) is int:
        return str(value)
    if isinstance(value, str) and value:
        if len(value) <= 128 and value.isascii() and value.isprintable() and not contains_credentials(value):
            return value
        return sha256(value.encode("utf-8", "backslashreplace")).hexdigest()
    return None


def _public_plan(value, *, acp=False):
    if not isinstance(value, list):
        return None
    if acp:
        value = [{"step": step.get("content"), "status": "inProgress" if step.get("status") == "in_progress"
                  else step.get("status")} for step in value[:16] if isinstance(step, dict)]
    steps = plan_steps(value[:16])
    return [{"step": _excerpt(step["step"]), "status": step["status"]} for step in steps] if steps is not None else None


def codex_public(frame):
    """Return a public semantic entry from an already qualified Codex frame."""
    method, params = frame.get("method"), _obj(frame.get("params"))
    item = _obj(params.get("item"))
    item_kind = item.get("type")
    if method == "turn/plan/updated":
        steps = _public_plan(params.get("plan"))
        if steps is not None:
            return {"kind": "plan", "steps": steps}
    if method not in ("item/started", "item/completed") or not (ident := _public_id(item.get("id"))):
        return None
    if isinstance(item_kind, str) and item_kind in _TOOL_LABELS:
        status = item.get("status")
        status = _TOOL_STATES.get(status) if isinstance(status, str) else None
        if method == "item/completed" and status not in _TOOL_END:
            status = "completed"
        return {"kind": "tool", "tool_id": ident, "title": _TOOL_LABELS[item_kind], "state": status or "in_progress"}
    if (item_kind == "agentMessage" and method == "item/completed" and item.get("phase") == "commentary"
            and isinstance(item.get("text"), str)):
        return {"kind": "message", "message_id": ident, "role": "commentary", "text": item["text"]}
    return None


def acp_public(update):
    """Interpret the public ACP update kinds while leaving private thought out."""
    kind = update.get("sessionUpdate")
    if kind == "plan":
        steps = _public_plan(update.get("entries"), acp=True)
        if steps is not None:
            return {"kind": "plan", "steps": steps}
    if kind == "agent_message_chunk":
        content = _obj(update.get("content"))
        if content.get("type") == "text" and isinstance(content.get("text"), str):
            return {"kind": "message", "role": "assistant", "message_id": _public_id(update.get("messageId")),
                    "text": content["text"], "chunk": True}
    if kind in ("tool_call", "tool_call_update") and (ident := _public_id(update.get("toolCallId"))):
        status = update.get("status")
        title = ("Command" if update.get("kind") == "execute" or update.get("name") in ("run_command", "Bash")
                 else _excerpt(update.get("title")))
        return {"kind": "tool", "tool_id": ident, "title": title or "Tool",
                "state": _TOOL_STATES.get(status, "unknown") if isinstance(status, str) else "unknown"}
    return None


class SummaryTranscript:
    """A bounded, ordered public transcript. Received positions need not all be public."""

    def __init__(self, turn_id, saved=None):
        saved = saved or {}
        self.turn_id = turn_id
        self.through_seq = saved.get("through_seq", 0)
        self.entries = deepcopy(saved.get("entries", []))
        omitted = saved.get("omitted", {})
        self.omitted = {key: omitted.get(key, default) for key, default in (
            ("count", 0), ("first_seq", None), ("last_seq", None), ("source_refs", 0),
        )}
        self.source_refs = list(saved.get("source_refs", ()))
        self.answer_ref = saved.get("answer_ref")
        self.attribution = saved.get("answer_attribution", {})
        self._chunk_entry = None
        self._chunk_prefix = ""
        self._chunk_tail = ""
        self._chunk_sensitive = False

    def advance(self, seq):
        if type(seq) is not int or not 0 < seq < 2**63:
            raise ValueError("Invalid transcript sequence")
        self.through_seq = max(self.through_seq, seq)

    def end_message(self):
        self._chunk_entry = None
        self._chunk_prefix = self._chunk_tail = ""
        self._chunk_sensitive = False

    def _omit(self, entry):
        omitted = self.omitted
        first, last = entry["first_seq"], entry["last_seq"]
        omitted["first_seq"] = first if omitted["first_seq"] is None else min(omitted["first_seq"], first)
        omitted["last_seq"] = last if omitted["last_seq"] is None else max(omitted["last_seq"], last)
        omitted["count"] += 1

    def _append(self, entry):
        position = len(self.entries)
        while position and self.entries[position - 1]["first_seq"] > entry["first_seq"]:
            position -= 1
        if (position == _KEEP_HEAD and self.omitted["last_seq"] is not None
                and entry["first_seq"] <= self.omitted["last_seq"]):
            self._omit(entry)
            return
        self.entries.insert(position, entry)
        if len(self.entries) > _MAX_ENTRIES:
            self._omit(self.entries.pop(_KEEP_HEAD))

    def add(self, seq, event):
        previous_seq = self.through_seq
        self.advance(seq)
        kind = event["kind"]
        entry = {"kind": kind, "first_seq": seq, "last_seq": seq}
        if kind == "message" and event.get("chunk"):
            if seq < previous_seq:
                # Late standalone chunks must not be joined across an observed boundary.
                self.end_message()
            chunk = event["text"]
            current = self._chunk_entry
            if current is None or current.get("message_id") != event["message_id"]:
                self.end_message()
                current = entry | {"message_id": event["message_id"], "role": event["role"], "characters": 0}
                self._append(current)
                self._chunk_entry = current
            self._chunk_prefix += chunk[:max(0, 160 - len(self._chunk_prefix))]
            self._chunk_sensitive |= contains_credentials(self._chunk_tail + chunk)
            self._chunk_tail = (self._chunk_tail + chunk)[-300:]
            current.update(last_seq=seq, characters=current["characters"] + len(chunk))
            current["excerpt"] = None if self._chunk_sensitive else _excerpt(self._chunk_prefix)
            return
        self.end_message()
        fields = {k: v for k, v in event.items() if k not in ("kind", "text", "chunk")}
        if kind == "message":
            fields.update(characters=len(event["text"]), excerpt=_excerpt(event["text"]))
        entry.update(fields)
        previous = self.entries[-1] if self.entries else {}
        if seq >= previous_seq and kind == "tool" and previous.get("kind") == "tool" and all(
            previous.get(key) == entry.get(key) for key in ("tool_id", "state")
        ):
            previous.update(last_seq=seq, title=entry["title"])
            return
        if kind in ("message", "plan") and (kind == "plan" or entry.get("message_id") is not None):
            # A complete revision updates the original semantic slot. ACP chunks
            # use the adjacent path above so a tool never disappears between segments.
            for prior in reversed(self.entries):
                if prior["kind"] == kind and prior.get("message_id") == entry.get("message_id"):
                    if seq >= prior["last_seq"]:
                        prior.update(fields, last_seq=seq)
                    return
        if any(item["kind"] == kind and item["first_seq"] == seq and item == entry for item in self.entries):
            return
        self._append(entry)

    def set_source(self, source):
        value = asdict(source)
        if value not in self.source_refs:
            self.source_refs.append(value)
            self.source_refs.sort(key=lambda item: (item["first_seq"], item["byte_offset"]))
            while len(self.source_refs) > 16:
                del self.source_refs[1]
                self.omitted["source_refs"] += 1

    def set_answer(self, seq, answer_ref, attribution, *, start_seq=None):
        if self.answer_ref == answer_ref and self.attribution == attribution:
            return
        self.answer_ref, self.attribution = answer_ref, attribution
        self.entries[:] = [entry for entry in self.entries if entry["kind"] != "final"]
        if attribution.get("final"):
            if start_seq is not None:
                for entry in self.entries:
                    if entry["kind"] == "message" and entry["role"] == "assistant" and entry["first_seq"] >= start_seq:
                        entry.pop("excerpt", None)
            self.add(seq, {"kind": "final", "answer_ref": answer_ref})

    def snapshot(self):
        def value():
            return {
                "format": "summary-v1", "turn_id": self.turn_id, "answer_attribution": self.attribution,
                "entries": self.entries, "through_seq": self.through_seq,
                "omitted": {**self.omitted, "coverage": "partial" if
                            self.omitted["count"] or self.omitted["source_refs"] else "complete"},
                "source_refs": self.source_refs, "answer_ref": self.answer_ref,
            }

        def size():
            return len(dumps(value(), sort_keys=True).encode("utf-8"))

        while size() > _SUMMARY_BYTES:
            if len(self.entries) > _KEEP_HEAD + 1:
                self._omit(self.entries.pop(_KEEP_HEAD))
            elif len(self.source_refs) > 1:
                del self.source_refs[1 if len(self.source_refs) > 2 else 0]
                self.omitted["source_refs"] += 1
            else:
                for entry in self.entries:
                    entry.pop("excerpt", None)
                    for step in entry.get("steps", ()):
                        step.pop("step", None)
                if size() > _SUMMARY_BYTES and self.source_refs:
                    self.source_refs.clear()
                    self.omitted["source_refs"] += 1
                if size() > _SUMMARY_BYTES:
                    raise ValueError("Transcript boundary fields exceed their storage budget")
        return value()


@dataclass(frozen=True, slots=True)
class SourceRef:
    provider: str
    root_alias: str
    relative_path: str
    source_id: str
    connection: str
    epoch: int
    turn: str
    byte_offset: int
    byte_length: int
    range_sha256: str
    encoding: str
    first_seq: int
    last_seq: int

    def __post_init__(self):
        if (self.provider not in ("codex", "kimi", "dsh", "agy")
                or self.encoding not in ("jsonl", "gzip-jsonl", "codex-rollout", "kimi-wire", "dsh-v4")
                or any(not isinstance(value, str) or not value or "\0" in value or len(value.encode("utf-8")) > limit
                       for value, limit in ((self.root_alias, 160), (self.relative_path, 1024), (self.source_id, 1024),
                                            (self.connection, 1024), (self.turn, 1024)))
                or not isinstance(self.range_sha256, str) or not _SHA.fullmatch(self.range_sha256)
                or any(type(value) is not int or not 0 <= value < 2**63 for value in (
                    self.epoch, self.byte_offset, self.byte_length, self.first_seq, self.last_seq))
                or not self.epoch or not 0 < self.byte_length <= _SOURCE_BYTES
                or self.byte_offset + self.byte_length >= 2**63
                or not 0 < self.first_seq <= self.last_seq):
            raise ValueError("Invalid native source reference")


class SourceUnavailable(Exception):
    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


def _native_directory(root, parts, stack):
    if any(part in ("", ".", "..") or "/" in part or "\\" in part or "\0" in part for part in parts):
        raise SourceUnavailable("access_denied")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    directory = os.open(root.anchor, flags)
    stack.callback(os.close, directory)
    for component in (*root.parts[1:], *parts):
        directory = os.open(component, flags, dir_fd=directory)
        stack.callback(os.close, directory)
    return directory


def _open_native(root, relative, stack):
    parts = relative.split("/")
    if any(part in ("", ".", "..") or "\\" in part or "\0" in part for part in parts):
        raise SourceUnavailable("access_denied")
    directory = _native_directory(root, parts[:-1], stack)
    fd = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    stack.callback(os.close, fd)
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode):
        raise SourceUnavailable("access_denied")
    return fd, info.st_size


def _strict_range(fd, offset, length, size):
    if offset + length > size:
        raise SourceUnavailable("short_read")
    blocks = []
    while length:
        raw = os.pread(fd, min(length, 64 * 1024), offset)
        if not raw:
            raise SourceUnavailable("short_read")
        blocks.append(raw)
        offset += len(raw)
        length -= len(raw)
    return b"".join(blocks)


def _json_lines(raw):
    # JSONL offsets are bytes and LF is the only record delimiter.
    if not raw.endswith(b"\n"):
        raise SourceUnavailable("binding_mismatch")
    for line in raw[:-1].split(b"\n"):
        frame = no_duplicate_json(line.decode("utf-8"))
        if not isinstance(frame, dict):
            raise SourceUnavailable("binding_mismatch")
        yield frame


def _same_id(left, right):
    return type(left) is type(right) and left == right


def _native_wire(raw, provider, session, turn):
    """Some native sources carry explicit session and turn on each wire record."""
    bound = False
    entries = []
    for frame in _json_lines(raw):
        params = _obj(frame.get("params"))
        if provider == "codex":
            native_turn = params.get("turnId", _obj(params.get("turn")).get("id"))
            same = _same_id(params.get("threadId"), session) and _same_id(native_turn, turn)
            event = codex_public(frame) if same else None
            item = _obj(params.get("item"))
            if (same and frame.get("method") == "item/completed" and item.get("type") == "agentMessage"
                    and item.get("phase") == "final_answer" and isinstance(item.get("text"), str)):
                event = {"kind": "message", "role": "final", "text": item["text"]}
        else:
            same = _same_id(params.get("sessionId"), session) and _same_id(params.get("turnId"), turn)
            event = acp_public(_obj(params.get("update"))) if same and frame.get("method") == "session/update" else None
        bound |= same
        if event is not None:
            if (event.get("chunk") and entries and entries[-1].get("chunk")
                    and event["message_id"] == entries[-1]["message_id"]):
                entries[-1]["text"].append(event["text"])
            else:
                if event.get("chunk"):
                    event["text"] = [event["text"]]
                entries.append(event)
        elif same and frame.get("method") in ("session/request_permission", "elicitation/create"):
            entries.append({"kind": "permission"})
    if not bound:
        raise SourceUnavailable("binding_mismatch")
    for entry in entries:
        if entry.get("chunk"):
            entry["text"] = "".join(entry["text"])
    return entries


def _rollout_event(frame):
    payload = _obj(frame.get("payload"))
    kind = payload.get("type")
    if frame.get("type") == "event_msg" and kind in ("exec_command_begin", "exec_command_end"):
        if ident := _public_id(payload.get("call_id")):
            state = "in_progress" if kind == "exec_command_begin" else (
                "failed" if type(payload.get("exit_code")) is int and payload["exit_code"] != 0 else "completed")
            return {"kind": "tool", "title": "Command", "tool_id": ident, "state": state}
    if frame.get("type") == "event_msg" and kind == "agent_message":
        text = payload.get("message")
        phase = payload.get("phase")
    elif (frame.get("type") == "response_item" and payload.get("type") == "message"
          and payload.get("role") == "assistant" and isinstance(payload.get("content"), list)):
        text = "".join(part["text"] for part in payload["content"] if isinstance(part, dict)
                       and part.get("type") == "output_text" and isinstance(part.get("text"), str))
        phase = payload.get("phase")
    else:
        return None
    if isinstance(text, str) and phase in ("commentary", "final_answer"):
        return {"kind": "message", "role": "final" if phase == "final_answer" else phase, "text": text}
    return None


def _rollout_entries(raw, header, session, turn):
    if header.get("type") != "session_meta" or _obj(header.get("payload")).get("id") != session:
        raise SourceUnavailable("binding_mismatch")
    scope, found = None, False
    entries = []
    for frame in _json_lines(raw):
        payload = _obj(frame.get("payload"))
        same_session = payload.get("thread_id", payload.get("session_id", session)) == session
        if frame.get("type") == "turn_context" or (
            frame.get("type") == "event_msg" and payload.get("type") in ("task_started", "turn_started")
        ):
            turn_id = payload.get("turn_id")
            scope = turn_id if same_session and isinstance(turn_id, str) and turn_id else None
            found |= _same_id(scope, turn)
        reported = payload.get("turn_id", scope)
        if same_session and _same_id(scope, turn) and _same_id(reported, turn):
            if event := _rollout_event(frame):
                if not entries or entries[-1] != event:
                    entries.append(event)
            if frame.get("type") == "event_msg" and payload.get("type") in ("task_complete", "turn_aborted"):
                scope = None
    if not found:
        raise SourceUnavailable("binding_mismatch")
    return entries


class NativeSources:
    """Trusted adapters register roots. Requests can select only a saved reference."""

    def __init__(self):
        self._roots = {}
        self._expired = set()

    def register(self, provider, alias, root):
        root = Path(root)
        if not root.is_absolute():
            raise ValueError("A native source root must be absolute")
        rooted = root.parent.resolve() / root.name
        key = provider, alias
        if self._roots.setdefault(key, rooted) != rooted:
            raise ValueError("Native source alias already names another root")

    def expire(self, source):
        self._expired.add(source)

    @staticmethod
    def _open_error(error):
        if error.errno == errno.ENOENT:
            return SourceUnavailable("missing")
        return SourceUnavailable("access_denied")

    def read(self, source, ref, binding, native_turn, *, prompt_sha256=None):
        if (source.provider, source.connection, source.epoch, source.turn) != (
                ref.provider, binding["connection_id"], binding["owner_epoch"], ref.turn_id
        ) or native_turn is None:
            raise SourceUnavailable("binding_mismatch")
        acp_log = source.encoding in ("kimi-wire", "dsh-v4")
        if not acp_log and source.source_id != binding["session_id"]:
            raise SourceUnavailable("binding_mismatch")
        root = self._roots.get((source.provider, source.root_alias))
        if root is None:
            raise SourceUnavailable("access_denied")
        if source in self._expired:
            raise SourceUnavailable("expired")
        try:
            with ExitStack() as stack:
                fd, size = _open_native(root, source.relative_path, stack)
                if acp_log:
                    from chancery.usage.modeb import read_acp_range

                    entries = read_acp_range(source, root, fd, size, binding["session_id"], prompt_sha256)
                else:
                    raw = _strict_range(fd, source.byte_offset, source.byte_length, size)
                    if sha256(raw).hexdigest() != source.range_sha256:
                        raise SourceUnavailable("digest_mismatch")
                    if source.encoding == "codex-rollout":
                        if source.provider != "codex":
                            raise SourceUnavailable("binding_mismatch")
                        header = os.pread(fd, _SOURCE_HEADER_BYTES, 0).split(b"\n", 1)
                        if len(header) != 2:
                            raise SourceUnavailable("binding_mismatch")
                        meta, = _json_lines(header[0] + b"\n")
                        entries = _rollout_entries(raw, meta, source.source_id, native_turn)
                    else:
                        if source.encoding == "gzip-jsonl":
                            decoder = zlib.decompressobj(31)
                            raw = decoder.decompress(raw, _SOURCE_BYTES + 1)
                            if (len(raw) > _SOURCE_BYTES or not decoder.eof
                                    or decoder.unconsumed_tail or decoder.unused_data):
                                raise SourceUnavailable("binding_mismatch")
                        entries = _native_wire(raw, ref.provider, source.source_id, native_turn)
        except OSError as exc:
            raise self._open_error(exc) from exc
        except (ValueError, RecursionError, zlib.error) as exc:
            raise SourceUnavailable("binding_mismatch") from exc
        for entry in entries:
            entry.pop("chunk", None)
            if "text" in entry:
                try:
                    entry["text"].encode("utf-8", errors="strict")
                except UnicodeError as exc:
                    raise SourceUnavailable("binding_mismatch") from exc
                if contains_credentials(entry["text"]):
                    del entry["text"]
                    entry["redacted"] = True
        return {"format": "native-v1", "turn_id": ref.turn_id, "entries": entries}

    def codex_rollout(self, alias, path, ref, native, first_seq, last_seq):
        """Discover a bounded, internally attributed Codex rollout interval."""
        from chancery.native.codex.rollout import _relative_rollout

        root = self._roots.get(("codex", alias))
        if root is None or path is None or native.native_turn_id is None or not last_seq:
            return None
        relative = _relative_rollout(root, Path(path), native.session_id)
        if relative is None:
            return None
        try:
            with ExitStack() as stack:
                fd, size = _open_native(root, relative.as_posix(), stack)
                head = os.pread(fd, _SOURCE_HEADER_BYTES, 0).split(b"\n", 1)
                if len(head) != 2:
                    return None
                meta, = _json_lines(head[0] + b"\n")
                # Bound the scan to the end of the native file. Older pinned
                # intervals remain readable without scanning the intervening bytes.
                start = max(0, size - _SOURCE_BYTES)
                segment = _strict_range(fd, start, size - start, size)
                cursor, found, end = start, None, None
                for chunk in segment.split(b"\n")[:-1]:
                    line = chunk + b"\n"
                    position, cursor = cursor, cursor + len(line)
                    if position == start and start:
                        continue
                    row, = _json_lines(line)
                    payload = _obj(row.get("payload"))
                    boundary = row.get("type") == "turn_context" or (
                        row.get("type") == "event_msg" and payload.get("type") in ("task_started", "turn_started")
                    )
                    if boundary:
                        if payload.get("turn_id") == native.native_turn_id:
                            found = position if found is None else found
                        elif found is not None:
                            break
                    if found is not None:
                        end = cursor
                if found is None or end is None:
                    return None
                raw = segment[found - start:end - start]
                _rollout_entries(raw, meta, native.session_id, native.native_turn_id)
                return SourceRef("codex", alias, relative.as_posix(), native.session_id, native.connection_id,
                                 native.owner_epoch, ref.turn_id, found, len(raw), sha256(raw).hexdigest(),
                                 "codex-rollout", max(1, first_seq), last_seq)
        except (OSError, ValueError, RecursionError, SourceUnavailable):
            return None
