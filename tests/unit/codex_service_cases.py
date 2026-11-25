"""Shared setup for the Codex task service regressions over offline stdio."""

import json
from textwrap import dedent

from contract.mcp_cases import accepted, details, eventually, pages, ref
from peers.codex_frames import (
    FINAL_TEXT, THREAD_ID, TURN_ID, agent_message_steps, completed_steps, frame, history_steps, initialize_steps,
    terminal_turn, thread_steps, turn_steps,
)
from peers.control import BINARIES


SECOND_TURN = frame("usage-second")["params"]["turnId"]
OTHER_TURN = "00000000-0000-7000-8000-000000000099"


def child_probe(lab, source, *, name="executor-probe"):
    directory = lab.directory / name
    directory.mkdir()
    (directory / "sitecustomize.py").write_text(dedent(source), encoding="utf-8")
    return {"PYTHONPATH": str(directory)}


def serve_codex(lab, *options, binary=BINARIES["codex"], **kwargs):
    return lab.serve("--codex-binary", binary, "--codex-home", lab.env["CODEX_HOME"], *options, **kwargs)


def opening(lab, *, thread_id=THREAD_ID):
    return [*initialize_steps(), *thread_steps(lab.workspace, thread_id=thread_id)]


def item_query(turn_id=TURN_ID):
    return {"method": "thread/items/list", "params": {"threadId": THREAD_ID, "turnId": turn_id}}


def terminal_frame(turn):
    return {"send": {"method": "turn/completed", "params": {"threadId": THREAD_ID, "turn": turn}}}


def final_item(text, turn_id=TURN_ID):
    return agent_message_steps(text=text, turn_id=turn_id)[-1]["send"]["params"]["item"]


def final_page(text, turn_id=TURN_ID):
    item = final_item(text, turn_id)
    entry = {"turnId": turn_id, "item": {key: item[key] for key in ("id", "type", "phase", "text")}}
    return {"result": {"data": [entry], "nextCursor": None}}


def finish_turn(lab, text=FINAL_TEXT, *, thread_id=THREAD_ID, turn_id=TURN_ID, usage=()):
    messages = completed_steps(thread_id=thread_id, turn_id=turn_id, text=text)
    return [
        *history_steps(lab.workspace, thread_id=thread_id, items={turn_id: [[final_item(text, turn_id)]]}),
        *messages[:-1],
        *({"send": frame(name, thread_id=thread_id, turn_id=turn_id)} for name in usage),
        messages[-1],
    ]


def start_with_answer_held(lab, *, after_gate=()):
    gate = "original-answer-held"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal_turn()),
        {"recv": item_query()}, {"gate": gate}, *after_gate,
    ])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", gate)
    head = head_when(mcp, receipt, lambda row: row["prompt_terminal"])
    assert not head["final"]
    return mcp, receipt, head


def head_when(mcp, receipt, predicate):
    head = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]), predicate)
    assert head["provider"] == "codex" and head["operation_id"] == receipt["operation_id"], head
    return head


def answer_text(mcp, head):
    page, text = pages(mcp, "result", task_id=head["task_id"], turn_id=head["turn_id"], limit=17)
    assert ref(page) == ref(head)
    return text


def delivered_answer(mcp, receipt, text=FINAL_TEXT, *, native_turn=TURN_ID, on_status=None):
    def final(row):
        if on_status is not None:
            on_status(row)
        return row["prompt_terminal"] and row["final"]

    head = head_when(mcp, receipt, final)
    assert head["state"] == "completed"
    assert selected_turn(mcp, head)["native_turn_id"] == native_turn
    assert answer_text(mcp, head) == text
    return head


def selected_turn(mcp, head):
    [turn] = details(mcp, head["task_id"], "turns", turn_id=head["turn_id"])["turns"]
    assert ref(turn) == ref(head)
    return turn


def report_usage(lab, task_id):
    run = lab.cli("usage", "report", "--state-dir", lab.root, "--provider", "codex", "--task-id", task_id)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)
