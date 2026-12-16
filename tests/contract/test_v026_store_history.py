"""Exercise paged native history alongside another Mode B service."""

from contextlib import closing
import sqlite3
from textwrap import dedent

import pytest

from peers.codex_frames import THREAD_ID, TURN_ID, completed_steps, history_steps, turn_steps
from peers.control import startup_steps
from tests.contract.mcp_cases import accepted, chunk, db_read, eventually, native_result, pages, prompt, settled
from tests.contract.v024_cases import connect
from tests.unit.codex_service_cases import child_probe, final_item, opening


pytestmark = pytest.mark.check_write_hold
PAGE_COUNT = 21
ANSWER = "Verified final answer after the full history."


def _history_pages():
    earlier = []
    for page in range(PAGE_COUNT - 1):
        earlier.append([
            final_item(f"Offline earlier item {page}: " + "x" * 2048, TURN_ID)
            | {"id": f"earlier-{page}-{ordinal}", "phase": "commentary"}
            for ordinal in range(16)
        ])
    return [*earlier, [final_item(ANSWER, TURN_ID)]]


def _history_peer(lab):
    terminal = completed_steps(text=ANSWER)[-1]
    return [*opening(lab), *turn_steps(), terminal,
            *history_steps(lab.workspace, thread_id=THREAD_ID, items={TURN_ID: _history_pages()}),
            {"gate": "keep-history-open"}]


def _page_probe(lab, *, pause=False, crash=False):
    witness = lab.directory / "history-first-page"
    release = lab.directory / "history-resume"
    env = child_probe(lab, dedent(f"""
        import os
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.codex import CodexDriver

        witness, release = Path({str(witness)!r}), Path({str(release)!r})
        consume = CodexDriver._consume_history_page
        def consume_page(self, requests, method, *args, **kwargs):
            result = consume(self, requests, method, *args, **kwargs)
            if method == "thread/items/list" and not witness.exists():
                witness.touch()
                if {crash!r}:
                    os._exit(78)
                if {pause!r}:
                    deadline = monotonic() + 10
                    while not release.exists():
                        assert monotonic() < deadline
                        sleep(.005)
            return result
        CodexDriver._consume_history_page = consume_page
    """), name="history-witness")
    return env, witness, release


@pytest.mark.parametrize("pause", [False, True], ids=["natural", "verification-delayed"])
def test_two_services_keep_live_work_during_full_native_history(lab, pause):
    session = "fixture-concurrent-kimi"
    lab.peers.plan("kimi", [*startup_steps("kimi", lab.workspace, session_id=session),
                            prompt(session, "held"), chunk("kimi", session, "Working"),
                            {"gate": "finish-other"}, native_result("held", stopReason="end_turn")])
    writer = connect(lab)
    live = accepted(writer.dispatch("kimi", key="independent"), "kimi")
    lab.peers.wait_gate("kimi", "finish-other")

    env, witness, release = _page_probe(lab, pause=pause)
    lab.peers.plan("codex", _history_peer(lab))
    observer = connect(lab, codex=True, env=env)
    history = accepted(observer.dispatch("codex", key="paged-history"), "codex")
    try:
        eventually(witness.exists, bool)
        with closing(sqlite3.connect(lab.root / "store/state.sqlite3", timeout=0.5)) as db:
            db.execute("BEGIN IMMEDIATE")
            db.rollback()
        current = writer.call("status", task_id=live["task_id"])
        assert current["in_flight"] and not current["prompt_terminal"]
        lab.peers.release("kimi", "finish-other")
        assert settled(writer, live["task_id"])["operation_id"] == live["operation_id"]
    finally:
        release.touch()

    head = eventually(lambda: observer.call("wait", task_id=history["task_id"], seconds=0.1),
                      lambda view: view.get("prompt_terminal") and view.get("final"))
    page, answer = pages(observer, "result", task_id=head["task_id"], turn_id=head["turn_id"], limit=17)
    assert page["final"] and answer == ANSWER
    assert len(lab.peers.received("codex", method="thread/items/list")) == PAGE_COUNT
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert writer.close() == observer.close() == 0


def test_interrupted_paged_history_cannot_publish_a_final_answer(lab):
    env, witness, _ = _page_probe(lab, crash=True)
    lab.peers.plan("codex", _history_peer(lab))
    observer = connect(lab, codex=True, env=env)
    receipt = accepted(observer.dispatch("codex", key="interrupted-history"), "codex")
    assert observer.process.wait(timeout=20) == 78 and witness.exists()
    assert len(lab.peers.received("codex", method="thread/items/list")) == 1
    terminal = db_read(lab, """
        SELECT b.terminal_kind,json_extract(b.attribution,'$.final'),a.body FROM turn b
        JOIN operation o ON o.id=b.op LEFT JOIN answer_blob a ON a.op=o.id WHERE o.operation_id=?
    """, (receipt["operation_id"],))
    assert terminal == [("completed", None, None)]
    reader = connect(lab, codex=True)
    replay = reader.dispatch("codex", key="interrupted-history")
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    head = reader.call("status", task_id=receipt["task_id"])
    assert head["prompt_terminal"] and not head["final"]
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert reader.close() == 0
