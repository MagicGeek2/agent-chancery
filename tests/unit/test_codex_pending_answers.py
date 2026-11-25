"""Keep eventual Codex answers bound to the durable original turn."""

import json

import pytest

from contract.mcp_cases import accepted, db_read, eventually, pages, ref
from peers.codex_frames import (
    THREAD_ID, TURN_ID, completed_steps, history_steps, initialize_steps, resume_steps, terminal_turn, turn_steps,
)
from unit.codex_service_cases import (
    SECOND_TURN, answer_text, child_probe, delivered_answer, final_item, final_page, finish_turn, head_when, item_query,
    opening, selected_turn, serve_codex, start_with_answer_held, terminal_frame,
)


@pytest.mark.parametrize("first_read", ["available", "temporary-rpc-error", "not-yet-visible", "incomplete-item",
                                      "repeated-list-failures"])
def test_original_answer_after_first_writer_history_lookup(lab, first_read):
    owner, _, original = start_with_answer_held(lab)
    terminal_ref = selected_turn(owner, original)["terminal_ref"]
    lookup_states = lab.directory / "old-history-lookups"
    env = {}
    if first_read == "incomplete-item":
        env = child_probe(lab, f"""
            from pathlib import Path
            from chancery.tasks.codex import CodexDriver

            recover = CodexDriver.recover_turn
            log_path = Path({str(lookup_states)!r})

            def observe(self, *args, **kwargs):
                native = recover(self, *args, **kwargs)
                if kwargs.get("answer_pending") and native == {TURN_ID!r}:
                    with log_path.open("a") as log:
                        print(self._recovering, file=log)
                return native

            CodexDriver.recover_turn = observe
        """, name="old-history-lookup-scope")
    client = serve_codex(lab, env=env)
    assert owner.close() == 0

    old_text = "The original answer after native history becomes available"
    history = history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(old_text)]]})
    transient = []
    rpc_error = {"error": {"code": -32603, "message": "history temporarily unavailable"}}
    empty = {"result": {"data": [], "nextCursor": None}}
    failed_lists = {"temporary-rpc-error": [rpc_error], "not-yet-visible": [empty],
                    "repeated-list-failures": [rpc_error, empty]}.get(first_read, [])
    for index, response in enumerate(failed_lists):
        label = f"transient-list-{index}"
        transient += [
            {"recv": {"method": "thread/turns/list", "params": {"threadId": THREAD_ID}}, "capture_id": label},
            {"send": response, "reply_to": label},
        ]
    if first_read == "incomplete-item":
        transient = [
            *history_steps(lab.workspace, turns=[[terminal_turn()]]),
            {"recv": item_query(), "capture_id": "incomplete-answer"},
            {"send": {"result": {"data": [{"turnId": TURN_ID, "item": dict(final_item(old_text), phase=None)}],
                                 "nextCursor": None}}, "reply_to": "incomplete-answer"},
        ]
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace), *turn_steps(turn_id=SECOND_TURN), *transient,
        *history, *finish_turn(lab, turn_id=SECOND_TURN),
    ], connection=2)
    receipt = accepted(client.call("followup", task_id=original["task_id"], request_key="recover-and-write",
                                   instruction="A separate, explicit followup"), "codex")
    # Observe the scheduled retry before asking any MCP tool for state.
    wanted = 2 if first_read == "incomplete-item" else 1
    eventually(lambda: [req for req in lab.peers.received("codex", connection=2, method="thread/items/list")
                        if req["params"]["turnId"] == TURN_ID], lambda found: len(found) >= wanted, timeout=6)
    new_turn = delivered_answer(client, receipt, native_turn=SECOND_TURN)
    assert new_turn["attached"] and new_turn["turn_id"] != original["turn_id"]
    assert len(lab.peers.received("codex", connection=2, method="thread/resume")) == 1
    assert len(lab.peers.received("codex", connection=2, method="turn/start")) == 1
    assert selected_turn(client, original)["terminal_ref"] == terminal_ref

    eventually(lambda: answer_text(client, original), lambda text: text == old_text)
    lists = [row["monotonic_ns"] for row in lab.peers.events("codex", connection=2)
             if row["event"] == "recv" and row["message"].get("method") == "thread/turns/list"]
    assert len(lists) == (2 if first_read == "incomplete-item" else len(failed_lists) + 1)
    for index, (earlier, later) in enumerate(zip(lists, lists[1:])):
        assert later - earlier >= (450_000_000 << index)
    if first_read == "incomplete-item":
        assert lookup_states.read_text().splitlines() == ["False", "False"]
    assert client.close() == 0
    assert lab.peers.events("codex", connection=3) == []


def test_live_read_only_observer_retries_another_turn_and_public_queries_wake_it(lab):
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal_turn()), {"recv": item_query()},
        {"gate": "first-answer-held"},
        *turn_steps(turn_id=SECOND_TURN, label="second-turn"), terminal_frame(terminal_turn(SECOND_TURN)),
        {"gate": "second-answer-held"},
    ])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "first-answer-held")
    first = head_when(owner, receipt, lambda row: row["prompt_terminal"])
    call = owner.begin_call("followup", task_id=first["task_id"], request_key="second", instruction="next round")
    lab.peers.release("codex", "first-answer-held")
    second = accepted(owner.receive_call(call), "codex")
    second = head_when(owner, second, lambda row: row["prompt_terminal"])
    lab.peers.wait_gate("codex", "second-answer-held")
    assert owner.close() == 0

    text1, text2 = "First answer recovers after an empty page", "Second answer on the same reader"
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace),
        {"recv": {"method": "thread/turns/list", "params": {"threadId": THREAD_ID}}, "capture_id": "empty-list"},
        {"send": {"result": {"data": [], "nextCursor": None}}, "reply_to": "empty-list"},
        *history_steps(lab.workspace, turns=[[terminal_turn(), terminal_turn(SECOND_TURN)]],
                       items={TURN_ID: [[final_item(text1)]]}),
        {"recv": item_query(SECOND_TURN), "capture_id": "second-answer"},
        {"gate": "second-read-in-flight"},
        {"send": final_page(text2, SECOND_TURN), "reply_to": "second-answer"},
    ], connection=2)
    wakes = lab.directory / "live-answer-wakeups"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.tasks.codex_controller import CodexController

        wake = CodexController.wake_pending_answers
        marker = Path({str(wakes)!r})

        def checked(self):
            if not wake(self):
                return False
            with marker.open("a") as log:
                log.write("wake\\n")
            return True

        CodexController.wake_pending_answers = checked
    """, name="public-answer-wake")
    reader = serve_codex(lab, env=env)
    lab.peers.wait_gate("codex", "second-read-in-flight", connection=2)
    eventually(lambda: lab.peers.received("codex", connection=2, method="thread/turns/list"),
               lambda lists: len(lists) == 3)
    # The second page is held while an automatic retry of the first turn
    # runs. All three read APIs must still notice this live controller.
    assert not reader.call("status", task_id=first["task_id"])["final"]
    [old] = reader.call("wait", tasks=[ref(first)], seconds=0)["completed"]
    assert ref(old) == ref(first) and not old["final"]
    assert answer_text(reader, first) == ""
    continuation = reader.call("result", section="turns", task_id=first["task_id"], turn_id=first["turn_id"],
                               offset=1, limit=1)
    assert ref(continuation) == ref(first) and continuation["offset"] == 1
    assert wakes.read_text().splitlines() == ["wake"] * 4
    lab.peers.release("codex", "second-read-in-flight", connection=2)
    eventually(lambda: answer_text(reader, first), lambda text: text == text1)
    assert ref(delivered_answer(reader, second, text2, native_turn=SECOND_TURN)) == ref(second)
    assert reader.close() == 0
    methods = {msg["method"] for msg in lab.peers.received("codex", connection=2)}
    assert methods == {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}
    assert lab.peers.events("codex", connection=3) == []


@pytest.mark.parametrize("fail_once", [False, True], ids=["normal", "local-receipt-failure"])
def test_writer_services_both_turns_after_a_recoverable_receipt_error(lab, fail_once):
    owner, _, original = start_with_answer_held(lab)
    marker = lab.directory / "receipt-failure"
    env = {}
    if fail_once:
        env = child_probe(lab, f"""
            from pathlib import Path
            from chancery.tasks.codex_controller import CodexController

            original = CodexController.emit
            marker = Path({str(marker)!r})

            def emit(self, event):
                if (event.get("kind") == "write_receipt" and event.get("method") == "turn/start"
                        and event.get("write_status") == "written" and not marker.exists()):
                    marker.touch()
                    raise OSError("offline one-time failure persisting the new turn receipt")
                return original(self, event)

            CodexController.emit = emit
        """, name="one-receipt-failure")
    client = serve_codex(lab, env=env)
    assert owner.close() == 0
    old_text, new_text = "Old completed answer", "New completed answer"
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace), *turn_steps(turn_id=SECOND_TURN),
        *finish_turn(lab, new_text, turn_id=SECOND_TURN),
        *history_steps(lab.workspace, turns=[[terminal_turn(), terminal_turn(SECOND_TURN)]],
                       items={TURN_ID: [[final_item(old_text)]], SECOND_TURN: [[final_item(new_text, SECOND_TURN)]]}),
    ], connection=2)
    receipt = accepted(client.call("followup", task_id=original["task_id"], request_key="followup-with-old-answer",
                                   instruction="Next turn"), "codex")
    try:
        eventually(lambda: answer_text(client, original), lambda text: text == old_text)
        assert marker.exists() == fail_once
        head = eventually(lambda: client.call("status", task_id=original["task_id"]),
                          lambda h: h["operation_id"] == receipt["operation_id"] and h["write_status"] == "written"
                          and h.get("turn_id") and selected_turn(client, h)["native_turn_id"] == SECOND_TURN)
        rows = db_read(lab, """
            SELECT payload FROM codex_evidence WHERE task_id=? AND kind='native_record'
            AND json_extract(payload,'$.direction')='in' AND json_extract(payload,'$.method')='turn/completed'
        """, (original["task_id"],))
        assert any(json.loads(raw)["frame"]["params"]["turn"]["id"] == SECOND_TURN for raw, in rows)
        assert len(lab.peers.received("codex", connection=2, method="turn/start")) == 1
        def public_outcome():
            row = client.call("status", task_id=original["task_id"])
            return (row["state"], row["prompt_terminal"], row["final"], answer_text(client, head))
        eventually(public_outcome, lambda value: value == ("completed", True, True, new_text), timeout=5)
    finally:
        assert client.close() == 0


def test_restart_preserves_original_answer_evidence(lab):
    text = "Text confirmed by the original writer"
    final = final_item(text)
    progress = dict(final_item("Earlier progress"), id="earlier-progress", phase="commentary")
    original_progress = dict(progress, phase=None)
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(),
        *history_steps(lab.workspace, items={TURN_ID: [[original_progress, final]]}),
        *completed_steps(text=text),
    ])
    first = serve_codex(lab)
    receipt = accepted(first.dispatch("codex"), "codex")
    original = head_when(first, receipt, lambda h: (h.get("answer_attribution") or {}).get("reason")
                         == "native_answer_phase_or_text_unknown")
    assert original["prompt_terminal"] and not original["final"]
    assert first.close() == 0

    def saved_frames(method):
        rows = db_read(lab, """
            SELECT payload FROM codex_evidence WHERE task_id=? AND kind='native_record'
            AND json_extract(payload,'$.direction')='in' AND json_extract(payload,'$.method')=?
        """, (original["task_id"], method))
        return [json.loads(raw)["frame"] for raw, in rows]

    # The same final item was stored from both sources before the restart.
    assert any(f["params"]["item"]["id"] == final["id"] and f["params"]["item"]["text"] == text
               for f in saved_frames("item/completed"))
    assert any(e["turnId"] == TURN_ID and e["item"]["id"] == final["id"] and e["item"]["text"] == text
               for f in saved_frames("thread/items/list") for e in f["result"]["data"])

    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[progress, final]]}),
    ], connection=2)
    reader = serve_codex(lab)

    def result():
        return pages(reader, "result", task_id=original["task_id"], turn_id=original["turn_id"])

    try:
        page, body = eventually(result, lambda value: value[0]["final"], timeout=5)
        assert page["turn_id"] == original["turn_id"] and body == text
    finally:
        assert reader.close() == 0
