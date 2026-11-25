"""Build editable stdio plans from selected Codex app-server frames."""

from __future__ import annotations

import json
import re
from copy import deepcopy
from functools import cache
from pathlib import Path

from .control import FIXTURES, _replace_text


@cache
def _records():
    path = FIXTURES / "codex-v024" / "frames.jsonl"
    return {row["name"]: row for row in map(json.loads, path.read_text(encoding="utf-8").splitlines())}


def frame(name, *, workspace=None, thread_id=None, turn_id=None):
    """Return an editable frame, with optional replacement of its primary native IDs."""
    value = deepcopy(_records()[name]["frame"])
    body = value.get("params", value.get("result", {}))
    thread = body.get("thread", {})
    turn = body.get("turn", {})
    current_thread = body.get("threadId", thread.get("id"))
    current_turn = body.get("turnId", turn.get("id"))
    if current_turn is None and (data := body.get("data")):
        current_turn = data[0].get("turnId", data[0].get("rootTurnId"))
    if current_thread is None and (cursor := body.get("nextCursor") or body.get("backwardsCursor")):
        current_thread = json.loads(cursor)["requestedThreadId"]
    if current_thread is None and "error" in value:
        match = re.search(r"00000000-0000-7000-8000-[0-9a-f]{12}", value["error"]["message"])
        if match:
            current_thread = match[0]
    replacements = {}
    if current_thread is not None and thread_id is not None:
        replacements[current_thread] = thread_id
    if current_turn is not None and turn_id is not None:
        replacements[current_turn] = turn_id
    if workspace is not None:
        replacements["<WORKSPACE>"] = str(workspace)
        replacements["<SCRATCH>"] = str(Path(workspace).parent / "scratch")
    return _replace_text(value, replacements)


THREAD_ID = frame("thread-start-result")["result"]["thread"]["id"]
TURN_ID = frame("turn-start-result")["result"]["turn"]["id"]
FINAL_TEXT = frame("final-completed")["params"]["item"]["text"]


def _send(name, *, reply_to=None, **bindings):
    message = frame(name, **bindings)
    step = {"send": message, "source": _records()[name]["source"]}
    if reply_to is not None:
        message.pop("id")
        step["reply_to"] = reply_to
    return step


def _gate(name):
    return [{"gate": name}] if name is not None else []


def initialize_steps(*, label="initialize"):
    return [
        {"recv": {"method": "initialize", "params": {"capabilities": {"experimentalApi": True}}},
         "capture_id": label},
        _send("initialized-result", reply_to=label),
        {"recv": {"method": "initialized"}},
    ]


def thread_steps(workspace, *, thread_id=THREAD_ID, label="thread"):
    return [
        {"recv": {"method": "thread/start", "params": {"cwd": str(workspace), "historyMode": "paginated"}},
         "capture_id": label},
        _send("thread-start-result", reply_to=label, workspace=workspace, thread_id=thread_id),
        _send("thread-started", workspace=workspace, thread_id=thread_id),
    ]


def resume_steps(workspace, *, thread_id=THREAD_ID, label="resume", active=False, conflict=False,
                 optional=False):
    params = {"threadId": thread_id, "cwd": str(workspace), "excludeTurns": True}
    name = ("second-writer-conflict" if conflict else
            "thread-resume-active" if active else "thread-resume-result")
    reply = _send(name, reply_to=label, workspace=workspace, thread_id=thread_id)
    fault = "native-writer-conflict" if conflict else None
    if optional:
        return [respond_to("thread/resume", params, reply["send"], source=reply["source"], fault=fault)]
    if fault:
        reply["fault"] = fault
    return [{"recv": {"method": "thread/resume", "params": params}, "capture_id": label}, reply]


def turn_steps(*, thread_id=THREAD_ID, turn_id=TURN_ID, label="turn", params=None, before_reply=None,
               before_started=None):
    return [
        {"recv": {"method": "turn/start", "params": {"threadId": thread_id, **(params or {})}},
         "capture_id": label},
        *_gate(before_reply),
        _send("turn-start-result", reply_to=label, turn_id=turn_id),
        *_gate(before_started),
        _send("thread-active", thread_id=thread_id),
        _send("turn-started", thread_id=thread_id, turn_id=turn_id),
    ]


def agent_message_steps(*, thread_id=THREAD_ID, turn_id=TURN_ID, text=FINAL_TEXT, item_id=None,
                        phase="final_answer"):
    kind = "commentary" if phase == "commentary" else "final"
    bindings = {"thread_id": thread_id, "turn_id": turn_id}
    started = frame(f"{kind}-started", **bindings)
    completed = frame(f"{kind}-completed", **bindings)
    item_id = item_id if item_id is not None else f"offline-{kind}-{turn_id}"
    for message in (started, completed):
        item = message["params"]["item"]
        item.update(id=item_id, phase=phase)
    completed["params"]["item"]["text"] = text
    # Split at a character boundary so clients must accumulate multiple delta frames.
    middle = len(text) // 2
    deltas = [
        {"method": "item/agentMessage/delta",
         "params": {"threadId": thread_id, "turnId": turn_id, "itemId": item_id, "delta": piece}}
        for piece in (text[:middle], text[middle:]) if piece
    ]
    return [{"send": message} for message in (started, *deltas, completed)]


def completed_steps(*, thread_id=THREAD_ID, turn_id=TURN_ID, text=FINAL_TEXT, before_completed=None):
    messages = agent_message_steps(thread_id=thread_id, turn_id=turn_id, text=text)
    terminal = _send("turn-completed", thread_id=thread_id, turn_id=turn_id)
    terminal["send"]["params"]["turn"]["items"] = [messages[-1]["send"]["params"]["item"]]
    return [*messages, *_gate(before_completed), _send("thread-idle", thread_id=thread_id), terminal]


def terminal_turn(turn_id=TURN_ID, *, status="completed", completed_at=True):
    name = "turn-interrupted" if status == "interrupted" else "turn-completed"
    turn = frame(name, turn_id=turn_id)["params"]["turn"]
    turn.update(status=status, items=[], itemsView="notLoaded")
    if not completed_at:
        turn.update(completedAt=None, durationMs=None)
    return turn


def user_item(client_id, *, text="OFFLINE_INPUT", item_id="offline-user"):
    item = frame("user-item-completed")["params"]["item"]
    item.update(id=item_id, clientId=client_id)
    item["content"][0]["text"] = text
    return item


def respond_to(method, params, reply, *, params_absent=(), source=None, fault=None):
    """Serve a request whenever it arrives after this rule, including at gates."""
    rule = {"recv": {"method": method, "params": params}, "send": reply}
    if params_absent:
        rule["params_absent"] = list(params_absent)
    if source is not None:
        rule["source"] = source
    return {"respond_to": rule} | ({"fault": fault} if fault else {})


def _page_steps(method, params, pages, *, errors=None):
    steps = []
    cursor = None
    scope = params.get("turnId", params.get("itemsView"))
    pages = pages or [[]]
    errors = errors or {}
    if errors.keys() - set(range(1, len(pages) + 1)):
        raise ValueError("history fault targets a page outside the plan")
    for number, data in enumerate(pages, start=1):
        next_cursor = (f"offline-{method}-{params['threadId']}-{scope}-{number + 1}"
                       if number < len(pages) else None)
        reply = ({"error": errors[number]} if number in errors else
                 {"result": {"data": data, "nextCursor": next_cursor, "backwardsCursor": None}})
        fault = f"{method.split('/')[-2]}-{scope}-{number}-error" if number in errors else None
        steps.append(respond_to(method, {**params, "cursor": cursor}, reply, fault=fault))
        if cursor is None:
            steps.append(respond_to(method, params, reply, params_absent=("cursor",), fault=fault))
        cursor = next_cursor
    return steps


def history_steps(workspace, *, thread_id=THREAD_ID, turns=None, items=None, items_view="notLoaded",
                  other_process=False, item_page_errors=None):
    """Serve turns as a list of pages and each turn's items as a list of pages.

    An item's page contains raw items or complete per-item envelopes for fault tests.
    Omitted turns/items leave their methods unscripted. Item page errors are
    keyed by native turn ID and one-based page number.
    """
    name = "thread-read-other-process" if other_process else "thread-read-result"
    read = frame(name, workspace=workspace, thread_id=thread_id)
    read.pop("id")
    steps = [respond_to("thread/read", {"threadId": thread_id}, read, source=_records()[name]["source"])]
    if turns is not None:
        steps.extend(_page_steps("thread/turns/list", {"threadId": thread_id, "itemsView": items_view}, turns))
    items = items or {}
    item_page_errors = item_page_errors or {}
    if item_page_errors.keys() - items.keys():
        raise ValueError("history fault targets a turn outside the plan")
    for turn_id, pages in items.items():
        envelopes = [
            [item if "item" in item else {"turnId": turn_id, "item": item,
                                        "startedAtMs": item.get("startedAtMs"),
                                        "completedAtMs": item.get("completedAtMs")} for item in page]
            for page in pages
        ]
        steps.extend(_page_steps("thread/items/list", {"threadId": thread_id, "turnId": turn_id}, envelopes,
                                 errors=item_page_errors.get(turn_id)))
    return steps


def callback_step(name, *, workspace=None, thread_id=THREAD_ID, turn_id=TURN_ID, rpc_id=None,
                  label=None):
    step = _send(name, workspace=workspace, thread_id=thread_id, turn_id=turn_id)
    if rpc_id is not None:
        step["send"]["id"] = rpc_id
    if label is not None:
        step["capture_id"] = label
    return step


def resolved_step(rpc_id, *, thread_id=THREAD_ID):
    step = _send("command-resolved", thread_id=thread_id)
    step["send"]["params"]["requestId"] = rpc_id
    return step
