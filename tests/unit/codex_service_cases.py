"""Shared setup for the Codex task service regressions over offline stdio."""

import json
import os
import subprocess
import sys
from textwrap import dedent

from chancery.native.process import ProcessExit, process_exit_state, process_identity
from contract.mcp_cases import accepted, details, eventually, pages, ref
from peers.codex_frames import (
    FINAL_TEXT, THREAD_ID, TURN_ID, agent_message_steps, completed_steps, frame, history_steps, initialize_steps,
    terminal_turn, thread_steps, turn_steps,
)
from peers.control import BINARIES


SECOND_TURN = frame("usage-second")["params"]["turnId"]
OTHER_TURN = "00000000-0000-7000-8000-000000000099"


def verify_peer_child(pid, parent_pid):
    identity = process_identity(pid)
    assert identity is not None, "The fixture did not witness the peer's process identity"
    if sys.platform == "darwin":
        from chancery.native.process import _darwin_process_info

        observed = _darwin_process_info(pid)
        assert observed is not None and observed.ppid == parent_pid
        assert process_identity(pid) == identity
        return identity
    parent = subprocess.run(
        ["/bin/ps", "-p", str(pid), "-o", "ppid="], check=True, capture_output=True, text=True, timeout=2,
    )
    assert parent.stdout.strip() == str(parent_pid) and process_identity(pid) == identity
    return identity


def signal_verified_peer(identity, sig):
    if process_exit_state(identity) is not ProcessExit.ALIVE:
        return False
    try:
        os.kill(identity["pid"], sig)
    except ProcessLookupError:
        return False
    return True


def child_probe(lab, source, *, name="executor-probe"):
    directory = lab.directory / name
    directory.mkdir()
    (directory / "sitecustomize.py").write_text(getattr(lab, "process_scope_probe", "") + dedent(source),
                                                encoding="utf-8")
    return {"PYTHONPATH": str(directory)}


def hold_answer_until_receive(expected):
    """Keep the writer on the answer publication step until the test frame is queued."""
    return dedent(f"""
        from threading import Event
        from chancery.native.codex.connection import AppServer
        from chancery.tasks.modeb_controller import ModeBController as CodexController

        received_after_answer = Event()
        enqueue_for_drain = AppServer._enqueue
        emit_before_drain = CodexController.codex_event

        def includes(actual, expected):
            if isinstance(expected, dict):
                return isinstance(actual, dict) and all(key in actual and includes(actual[key], value)
                                                       for key, value in expected.items())
            return actual == expected

        def enqueue_witness(self, packet, *, complete):
            enqueue_for_drain(self, packet, complete=complete)
            if complete and includes(packet.message, {expected!r}):
                received_after_answer.set()

        def pause_after_answer(self, event):
            ref = emit_before_drain(self, event)
            if event['kind'] == 'answer':
                assert received_after_answer.wait(12), 'the expected frame never reached the receive queue'
            return ref

        AppServer._enqueue = enqueue_witness
        CodexController.codex_event = pause_after_answer
    """)


def serve_codex(lab, *options, binary=BINARIES["codex"], **kwargs):
    return lab.serve("--codex-binary", binary, "--codex-home", lab.env["CODEX_HOME"], *options, **kwargs)


def wait_for_codex_retirement(lab, task, *, epoch=1):
    from tests.contract.mcp_cases import released_owner

    eventually(lambda: released_owner(lab, task, epoch), bool)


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


def start_with_answer_held(lab, *, after_gate=(), env=None):
    gate = "original-answer-held"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal_turn()),
        {"recv": item_query()}, {"gate": gate}, *after_gate,
    ])
    mcp = serve_codex(lab, env=env)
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
    turns = details(mcp, head["task_id"], "turns", turn_id=head["turn_id"])
    [turn] = [item for item in turns if item["turn_id"] == head["turn_id"]]
    assert ref(turn) == ref(head)
    return turn


def report_usage(lab, task_id):
    run = lab.cli("usage", "report", "--state-dir", lab.root, "--provider", "codex", "--task-id", task_id)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)
