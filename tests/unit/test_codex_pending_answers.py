"""Keep eventual Codex answers bound to the durable original turn."""

import json
from time import time

import pytest

from contract.mcp_cases import accepted, codex_evidence_rows, db_read, eventually, pages, ref, retired
from peers.codex_frames import (
    THREAD_ID, TURN_ID, agent_message_steps, completed_steps, history_steps, initialize_steps, plan_codex_resume,
    steer_steps, terminal_turn, turn_steps, user_item,
)
from unit.codex_service_cases import (
    SECOND_TURN, answer_text, child_probe, delivered_answer, final_item, final_page, finish_turn, head_when, item_query,
    opening, selected_turn, serve_codex, terminal_frame, wait_for_codex_retirement, wait_for_due_answer_probes,
)


def _observation_clock(lab):
    path = lab.directory / "observation-clock"

    def set_time(stamp):
        staging = path.with_suffix(".next")
        staging.write_text(str(stamp))
        staging.replace(path)

    set_time(int(time()))
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.state import codex_observation

        codex_observation.time = lambda: float(Path({str(path)!r}).read_text())
    """, name="virtual-answer-observation-clock")
    return env, set_time


def _observation(lab):
    return db_read(lab, """
        SELECT revision,expires_at,next_at,ended_at,last_probe_at,probe_epoch FROM codex_answer_observation
    """)[0]


_RETRYABLE_ITEM_ERROR = {TURN_ID: {1: {"code": -32603, "message": "offline retryable error"}}}


@pytest.mark.parametrize("expiry", [False, True], ids=["late-notifications", "expiry-after-retry"])
def test_answer_read_retry_wakes_for_bound_notifications_or_retires_at_expiry(lab, expiry):
    env, set_time = _observation_clock(lab)
    stopped = terminal_turn()
    text = "Delayed final from the original turn"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(stopped), *history_steps(lab.workspace, items={TURN_ID: [[]]}),
    ])
    late_notifications = [
        {"gate": "allow-answer-notifications"},
        *agent_message_steps(text=text)[1:],
        {"recv": item_query(), "capture_id": "notified-read"},
        {"send": final_page(text), "reply_to": "notified-read"},
    ]
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[stopped]]),
        {"recv": item_query(), "capture_id": "first-read"},
        {"send": {"error": _RETRYABLE_ITEM_ERROR[TURN_ID][1]}, "reply_to": "first-read", "fault": "retryable"},
        *([] if expiry else late_notifications),
    ], connection=2)
    writer = serve_codex(lab, env=env)
    receipt = accepted(writer.dispatch("codex"), "codex")
    task_id = receipt["task_id"]
    wait_for_codex_retirement(lab, task_id)
    assert writer.close() == 0
    revision, expires, *_ = _observation(lab)
    now = expires - (0.125 if expiry else 45)
    set_time(now)
    reader = serve_codex(lab, env=env)
    lab.peers.wait_for("codex", lambda row: row["event"] == "fault_hit", connection=2)
    saved = eventually(lambda: _observation(lab), lambda row: row[4] == now and row[5] is None)
    assert saved[0] == revision and saved[3] is None and saved[2] > now

    if expiry:
        set_time(expires)
        eventually(lambda: _observation(lab), lambda row: row[3] is not None)
        lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2)
        eventually(lambda: db_read(lab, "SELECT owner_id IS NULL FROM codex_task"), lambda rows: rows == [(1,)])
        head = reader.call("status", task_id=task_id)
        assert head["answer_attribution"]["observation_end_basis"]["local_end"]["reason"] == "native_final_answer_missing"
        assert len(lab.peers.received("codex", connection=2, method="thread/items/list")) == 1
        assert not lab.peers.events("codex", connection=3)
    else:
        set_time(now + 0.125)
        lab.peers.release("codex", "allow-answer-notifications", connection=2)
        eventually(lambda: lab.peers.received("codex", connection=2, method="thread/items/list"),
                   lambda rows: len(rows) == 2)
        final = delivered_answer(reader, receipt, text)
        events = db_read(lab, """
            SELECT event_id,turn_id,json_extract(payload,'$.answer_observation') FROM codex_evidence
            WHERE kind='native_record' AND json_type(payload,'$.receive_seq')='integer'
              AND json_extract(payload,'$.method') IN ('item/agentMessage/delta','item/completed')
            ORDER BY event_id
        """)
        binding = {"operation_id": final["operation_id"], "turn_id": final["turn_id"], "native_turn_id": TURN_ID}
        assert len(events) == 3 and all(turn_id is None and json.loads(scope) == binding for _, turn_id, scope in events)
        assert revision < _observation(lab)[0] == events[-1][0]
        assert len(lab.peers.received("codex", connection=2, method="thread/items/list")) == 2
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert reader.close() == 0


def test_bound_notification_reopens_an_expired_answer_on_the_live_writer(lab):
    env, set_time = _observation_clock(lab)
    stopped = terminal_turn()
    text = "The expired answer arrived during an independent followup"
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(stopped), *history_steps(lab.workspace, items={TURN_ID: [[]]}),
    ])
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN), *history_steps(lab.workspace, turns=[[stopped]]),
        {"recv": item_query(), "capture_id": "attempt-before-expiry"},
        {"send": {"error": _RETRYABLE_ITEM_ERROR[TURN_ID][1]}, "reply_to": "attempt-before-expiry", "fault": "retryable"},
        {"gate": "after-expiry"}, *agent_message_steps(text=text)[1:],
        {"recv": item_query(), "capture_id": "attempt-after-notice"},
        {"send": final_page(text), "reply_to": "attempt-after-notice"},
        {"gate": "complete-followup"}, *finish_turn(lab, turn_id=SECOND_TURN),
    ])
    mcp = serve_codex(lab, env=env)
    first = accepted(mcp.dispatch("codex"), "codex")
    task_id = first["task_id"]
    wait_for_codex_retirement(lab, task_id)
    (turn_id, terminal_ref), = db_read(lab, "SELECT turn_id,json_extract(outcome_json,'$.terminal_ref') FROM codex_task_turn")
    revision, expires, *_ = _observation(lab)
    followup = accepted(mcp.call("followup", task_id=task_id, request_key="separate-live-turn",
                                instruction="Keep a second operation active"), "codex")
    lab.peers.wait_for("codex", lambda row: row["event"] == "recv" and row["message"].get("method") == "turn/start",
                       connection=2)
    set_time(expires - 0.125)
    lab.peers.wait_gate("codex", "after-expiry", connection=2)
    eventually(lambda: _observation(lab), lambda row: row[4] == expires - 0.125 and row[5] is None)
    set_time(expires)
    eventually(lambda: _observation(lab), lambda row: row[3] == expires)
    assert not any(row["event"] == "exit" for row in lab.peers.events("codex", connection=2))
    assert len(lab.peers.received("codex", connection=2, method="thread/items/list")) == 1
    lab.peers.release("codex", "after-expiry", connection=2)
    lab.peers.wait_gate("codex", "complete-followup", connection=2)
    saved = eventually(lambda: _observation(lab), lambda row: row[0] > revision and row[3] is None)
    assert saved[1] > expires

    original = first | {"turn_id": turn_id}
    eventually(lambda: answer_text(mcp, original), lambda value: value == text)
    (kind, after_ref), = db_read(lab, """
        SELECT terminal_kind,json_extract(outcome_json,'$.terminal_ref') FROM codex_task_turn WHERE turn_id=?
    """, (turn_id,))
    assert (kind, after_ref) == ("native_stop", terminal_ref)
    assert len(lab.peers.received("codex", connection=2, method="thread/items/list")) == 2
    lab.peers.release("codex", "complete-followup", connection=2)
    delivered_answer(mcp, followup, native_turn=SECOND_TURN)
    assert all(len(lab.peers.received("codex", connection=conn, method="turn/start")) == 1 for conn in (1, 2))
    assert mcp.close() == 0


def test_pending_steer_shares_terminal_scan_deadline_and_public_limit(lab):
    env, set_time = _observation_clock(lab)
    instruction = "Follow the original turn's steering message"
    stopped = terminal_turn()
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), *steer_steps(instruction), {"gate": "before-terminal"},
        terminal_frame(stopped),
        *history_steps(lab.workspace, items={TURN_ID: [[]]}, item_page_errors=_RETRYABLE_ITEM_ERROR),
    ])
    writer = serve_codex(lab, env=env)
    receipt = accepted(writer.dispatch("codex"), "codex")
    original = head_when(writer, receipt, lambda row: row["native_start_evidence"])
    task_id, turn_id = original["task_id"], original["turn_id"]
    steer = writer.call("steer", task_id=task_id, instruction=instruction, request_key="pending-original-steer")
    assert steer["state"] == "accepted"
    [(steer_client_id,)] = db_read(lab, "SELECT client_user_message_id FROM v025_steer")
    lab.peers.release("codex", "before-terminal")
    lab.peers.wait_for("codex", lambda event: event["event"] == "fault_hit", connection=1)
    wait_for_codex_retirement(lab, task_id)
    assert writer.close() == 0
    _, expires, _, ended, *_ = _observation(lab)
    assert ended is None
    set_time(expires + 1)
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace, turns=[[]],
                                            items={TURN_ID: [[user_item(steer_client_id, text=instruction)]]}),
    ], connection=2)
    reader = serve_codex(lab, env=env)
    eventually(lambda: _observation(lab), lambda row: row[3] is not None)
    assert lab.peers.events("codex", connection=2) == []

    for _ in range(3):
        assert reader.call("status", task_id=task_id)["prompt_terminal"]
    lab.peers.wait_for("codex", lambda event: event["event"] == "exit", connection=2)
    [state, evidence] = db_read(lab, "SELECT state,evidence_json FROM v025_steer")[0]
    assert state == "in_turn"
    assert any(proof["kind"] == "history_item" for proof in json.loads(evidence))
    result = reader.call("result", task_id=task_id, turn_id=turn_id)
    assert not result["final"]
    assert result["answer_attribution"]["observation_end_basis"]["local_end"]["reason"] == "native_final_answer_missing"
    assert [len(lab.peers.received("codex", connection=2, method=rpc)) for rpc in (
        "thread/turns/list", "thread/items/list",
    )] == [1, 1]
    assert not lab.peers.events("codex", connection=3)
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    assert reader.close() == 0


def prepare_writer_answer_lookup(lab, *, env):
    # Start the followup service before creating a pending answer. A service
    # starting after retirement can legitimately use connection 2 as a reader.
    client = serve_codex(lab, env=env)
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), terminal_frame(terminal_turn()),
        {"recv": item_query()}, {"gate": "original-answer-held"},
    ])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "original-answer-held")
    # A public query here could also attach a reader after the writer retires.
    [(turn_id, native_id, terminal, outcome)] = db_read(lab, """
        SELECT turn_id, native_turn_id, terminal_kind, outcome_json FROM codex_task_turn
        WHERE task_id=? AND operation_id=?
    """, (receipt["task_id"], receipt["operation_id"]))
    facts = json.loads(outcome)
    assert (native_id, terminal, facts["stop_reason"]) == (TURN_ID, "native_stop", "completed")
    assert not facts.get("final")
    wait_for_codex_retirement(lab, receipt["task_id"])
    assert owner.close() == 0
    return client, ref(receipt) | {"turn_id": turn_id}, facts["terminal_ref"]


@pytest.mark.parametrize("first_read", ["available", "temporary-rpc-error", "not-yet-visible", "incomplete-item",
                                      "repeated-list-failures"])
def test_original_answer_after_first_writer_history_lookup(lab, first_read):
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
    client, original, terminal_ref = prepare_writer_answer_lookup(lab, env=env)

    old_text = "The original answer after native history becomes available"
    history = history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[final_item(old_text)]]})
    transient = []
    rpc_error = {"error": {"code": -32603, "message": "history temporarily unavailable"}}
    empty = {"result": {"data": [], "nextCursor": None}}
    failed_lists = {"temporary-rpc-error": [rpc_error], "not-yet-visible": [empty],
                    "repeated-list-failures": [rpc_error, empty]}.get(first_read, [])
    for index, response in enumerate(failed_lists):
        label = f"transient-list-{index}"
        item_label = f"transient-items-{index}"
        transient += [
            {"recv": {"method": "thread/turns/list", "params": {"threadId": THREAD_ID}}, "capture_id": label},
            {"send": response, "reply_to": label},
            {"recv": item_query(), "capture_id": item_label},
            {"send": empty, "reply_to": item_label},
        ]
    if first_read == "incomplete-item":
        transient = [
            *history_steps(lab.workspace, turns=[[terminal_turn()]]),
            {"recv": item_query(), "capture_id": "incomplete-answer"},
            {"send": {"result": {"data": [{"turnId": TURN_ID, "item": dict(final_item(old_text), phase=None)}],
                                 "nextCursor": None}}, "reply_to": "incomplete-answer"},
        ]
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN), *transient, *history, {"gate": "before-new-terminal"},
        *finish_turn(lab, turn_id=SECOND_TURN),
    ])
    receipt = accepted(client.call("followup", task_id=original["task_id"], request_key="recover-and-write",
                                   instruction="A separate, explicit followup"), "codex")
    # Observe the scheduled retry before asking any MCP tool for state.
    wanted = 2 if first_read == "incomplete-item" else len(failed_lists) + 1
    eventually(lambda: [req for req in lab.peers.received("codex", connection=2, method="thread/items/list")
                        if req["params"]["turnId"] == TURN_ID], lambda found: len(found) >= wanted, timeout=6)
    eventually(lambda: answer_text(client, original), lambda text: text == old_text)
    lab.peers.release("codex", "before-new-terminal", connection=2)
    new_turn = delivered_answer(client, receipt, native_turn=SECOND_TURN)
    assert new_turn["turn_id"] != original["turn_id"]
    retired(lab, client, new_turn["task_id"], epoch=2)
    assert len(lab.peers.received("codex", connection=2, method="thread/resume")) == 1
    assert len(lab.peers.received("codex", connection=2, method="turn/start")) == 1
    assert selected_turn(client, original)["terminal_ref"] == terminal_ref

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
    ])
    plan_codex_resume(lab, [
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[]], SECOND_TURN: [[]]}),
        *turn_steps(turn_id=SECOND_TURN, label="second-turn"), terminal_frame(terminal_turn(SECOND_TURN)),
        {"gate": "second-answer-held"},
    ])
    owner = serve_codex(lab)
    receipt = accepted(owner.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "first-answer-held")
    first = head_when(owner, receipt, lambda row: row["prompt_terminal"])
    lab.peers.release("codex", "first-answer-held")
    wait_for_codex_retirement(lab, first["task_id"])
    second = accepted(owner.call("followup", task_id=first["task_id"], request_key="second",
                                 instruction="next round"), "codex")
    second = head_when(owner, second, lambda row: row["prompt_terminal"])
    assert not second["final"]
    lab.peers.wait_gate("codex", "second-answer-held", connection=2)
    assert owner.close() == 0
    wait_for_due_answer_probes(lab, first["task_id"])

    text1, text2 = "First answer recovers after an empty page", "Second answer on the same reader"
    lab.peers.plan("codex", [
        *initialize_steps(), *history_steps(lab.workspace),
        {"recv": {"method": "thread/turns/list", "params": {"threadId": THREAD_ID}}, "capture_id": "empty-list"},
        {"send": {"result": {"data": [], "nextCursor": None}}, "reply_to": "empty-list"},
        *history_steps(lab.workspace, turns=[[terminal_turn(), terminal_turn(SECOND_TURN)]], items={TURN_ID: [[]]}),
        {"recv": item_query(SECOND_TURN), "capture_id": "second-answer"},
        {"gate": "second-read-in-flight"},
        {"send": final_page(text2, SECOND_TURN), "reply_to": "second-answer"},
        *history_steps(lab.workspace, turns=[[terminal_turn(), terminal_turn(SECOND_TURN)]],
                       items={TURN_ID: [[final_item(text1)]]}),
    ], connection=3)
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
    lab.peers.wait_gate("codex", "second-read-in-flight", connection=3)
    eventually(lambda: lab.peers.received("codex", connection=3, method="thread/turns/list"),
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
    lab.peers.release("codex", "second-read-in-flight", connection=3)
    eventually(lambda: answer_text(reader, first), lambda text: text == text1)
    assert ref(delivered_answer(reader, second, text2, native_turn=SECOND_TURN)) == ref(second)
    assert reader.close() == 0
    methods = {msg["method"] for msg in lab.peers.received("codex", connection=3)}
    assert methods == {"initialize", "initialized", "thread/read", "thread/turns/list", "thread/items/list"}
    assert lab.peers.events("codex", connection=4) == []


@pytest.mark.parametrize("fail_once", [False, True], ids=["normal", "local-receipt-failure"])
def test_writer_services_both_turns_after_a_recoverable_receipt_error(lab, fail_once):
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
    client, original, _ = prepare_writer_answer_lookup(lab, env=env)
    old_text, new_text = "Old completed answer", "New completed answer"
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN),
        *history_steps(lab.workspace, turns=[[terminal_turn(), terminal_turn(SECOND_TURN)]],
                       items={TURN_ID: [[final_item(old_text)]], SECOND_TURN: [[final_item(new_text, SECOND_TURN)]]}),
        {"gate": "before-new-terminal"}, *finish_turn(lab, new_text, turn_id=SECOND_TURN),
    ])
    receipt = accepted(client.call("followup", task_id=original["task_id"], request_key="followup-with-old-answer",
                                   instruction="Next turn"), "codex")
    try:
        eventually(lambda: answer_text(client, original), lambda text: text == old_text)
        assert marker.exists() == fail_once
        lab.peers.release("codex", "before-new-terminal", connection=2)
        head = eventually(lambda: client.call("status", task_id=original["task_id"]),
                          lambda h: h["operation_id"] == receipt["operation_id"] and h["write_status"] == "written"
                          and h["prompt_terminal"]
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
        rows = codex_evidence_rows(lab, "task_id=? AND kind='native_record'", (original["task_id"],))
        return [raw["frame"] for row in rows if (raw := json.loads(row["payload"])).get("method") == method
                and raw.get("direction") == "in"]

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
