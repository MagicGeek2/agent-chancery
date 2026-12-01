"""Read the public portion of a single original turn."""

from contextlib import ExitStack
import json
import os

from chancery.common import ToolError
from chancery.hosts.render import progress_summary
from chancery.text import commentary_excerpt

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
