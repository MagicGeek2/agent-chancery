"""Keep eventual Codex answers bound to the durable original turn."""

import pytest

from contract.mcp_cases import accepted, eventually, pages, ref, retired
from peers.codex_frames import (
    THREAD_ID, TURN_ID, agent_message_steps, completed_steps, history_steps, initialize_steps, plan_codex_resume,
    steer_steps, terminal_turn, turn_steps, user_item,
)
from unit.codex_service_cases import (
    SECOND_TURN, answer_text, child_probe, delivered_answer, final_item, final_page, finish_turn, head_when, item_query,
    opening, selected_turn, serve_codex, start_with_answer_held, terminal_frame,
)
from unit.test_codex_service_recovery import observable_processes


_RETRYABLE = {"error": {"code": -32603, "message": "offline retryable error"}}


def scoped_item_reads(lab, connection, native_turn=TURN_ID):
    rows = lab.peers.received("codex", connection=connection, method="thread/items/list")
    return [row for row in rows if row["params"]["threadId"] == THREAD_ID and row["params"]["turnId"] == native_turn]


def preserved_answer(mcp, original, text):
    page, body = pages(mcp, "result", task_id=original["task_id"], turn_id=original["turn_id"])
    assert page["final"] and ref(page) == ref(original) and body == text
    return page["snapshot_sha256"]


@pytest.mark.parametrize("expiry", [False, True], ids=["late-notifications", "expiry-after-retry"])
def test_answer_read_retry_wakes_for_bound_notifications_or_retires_at_expiry(lab, expiry, observable_processes):
    stopped = terminal_turn()
    text = "Delayed final from the original turn"
    writer, receipt, original = start_with_answer_held(lab)
    assert writer.close() == 0
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[stopped]]),
        {"recv": item_query(), "capture_id": "first-read"}, {"gate": "first-retry"},
        {"send": _RETRYABLE, "reply_to": "first-read"}], connection=2)
    last_connection = 4 if expiry else 3
    for connection in range(3, last_connection + 1):
        body = _RETRYABLE if expiry else final_page(text)
        late = [] if expiry else agent_message_steps(text=text)[1:]
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[stopped]]),
            {"recv": item_query(), "capture_id": "next-read"}, *late, {"send": body, "reply_to": "next-read"}],
            connection=connection)
    reader = serve_codex(lab)
    lab.peers.wait_gate("codex", "first-retry", connection=2)
    pending = reader.call("status", task_id=original["task_id"])
    assert ref(pending) == ref(original) and pending["prompt_terminal"] and not pending["final"]
    lab.peers.release("codex", "first-retry", connection=2)
    if expiry:
        lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=last_connection, timeout=15)
        head = reader.call("status", task_id=original["task_id"])
        assert ref(head) == ref(original) and not head["final"] and head["answer_attribution"]["reason"]
        assert not lab.peers.events("codex", connection=last_connection + 1)
    else:
        final = delivered_answer(reader, receipt, text)
        assert ref(final) == ref(original) and final["terminal_basis"] == original["terminal_basis"]
    for connection in range(2, last_connection + 1):
        assert len(scoped_item_reads(lab, connection)) == 1
        assert not lab.peers.received("codex", connection=connection, method="turn/start")
    assert reader.close() == 0


def test_bound_notification_reopens_an_expired_answer_on_the_live_writer(lab):
    text = "The answer appeared after an empty page"
    stopped = terminal_turn()
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), terminal_frame(stopped),
        {"recv": item_query(), "capture_id": "without-final"},
        {"send": {"result": {"data": [], "nextCursor": None}}, "reply_to": "without-final"},
        {"gate": "former-missing-answer"}, *agent_message_steps(text=text)[1:],
        {"recv": item_query(), "capture_id": "with-final"}, {"send": final_page(text), "reply_to": "with-final"},
        {"gate": "verified-on-original-writer"}])
    writer = serve_codex(lab)
    receipt = accepted(writer.dispatch("codex"), "codex")
    missing = head_when(writer, receipt, lambda row: row["answer_attribution"].get("reason") == "native_final_answer_missing")
    assert missing["prompt_terminal"] and not missing["final"]
    lab.peers.release("codex", "former-missing-answer")
    final = delivered_answer(writer, receipt, text)
    assert ref(final) == ref(missing) and final["terminal_basis"] == missing["terminal_basis"]
    assert len(scoped_item_reads(lab, 1)) == 2
    assert not lab.peers.events("codex", connection=2)
    assert writer.close() == 0


def test_pending_steer_shares_terminal_scan_deadline_and_public_limit(lab):
    instruction = "Follow the original turn's steering message"
    stopped = terminal_turn()
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *steer_steps(instruction), {"gate": "before-terminal"},
        terminal_frame(stopped), {"recv": item_query()}, {"gate": "read-interrupted"}])
    writer = serve_codex(lab)
    receipt = accepted(writer.dispatch("codex"), "codex")
    original = head_when(writer, receipt, lambda row: row["native_start_evidence"])
    args = {"task_id": original["task_id"], "instruction": instruction, "request_key": "pending-original-steer"}
    steer = writer.call("steer", **args)
    assert steer["state"] == "accepted"
    [sent] = lab.peers.received("codex", method="turn/steer")
    client = sent["params"]["clientUserMessageId"]
    lab.peers.release("codex", "before-terminal")
    terminal = head_when(writer, receipt, lambda row: row["prompt_terminal"])
    assert ref(terminal) == ref(original) and not terminal["final"]
    assert writer.close() == 0
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[stopped]],
        items={TURN_ID: [[user_item(client, text=instruction)]]})], connection=2)
    reader = serve_codex(lab)
    checked = eventually(lambda: reader.call("steer", **args), lambda row: row.get("state") == "in_turn")
    assert checked["replayed"] and ref(checked) == ref(original) and checked["steer_id"] == steer["steer_id"]
    page = reader.call("result", task_id=original["task_id"], turn_id=original["turn_id"])
    assert ref(page) == ref(original) and page["prompt_terminal"] and not page["final"]
    assert len(scoped_item_reads(lab, 2)) == 1
    assert not lab.peers.received("codex", connection=2, method="turn/steer")
    assert len(lab.peers.received("codex", method="turn/start")) == 1 and reader.close() == 0


@pytest.mark.parametrize("first_read", ["available", "temporary-rpc-error", "not-yet-visible", "incomplete-item",
                                      "repeated-list-failures"])
def test_original_answer_after_first_writer_history_lookup(lab, first_read, observable_processes):
    writer, receipt, original = start_with_answer_held(lab)
    assert writer.close() == 0
    text = "The original answer after native history becomes available"
    empty = {"result": {"data": [], "nextCursor": None}}
    incomplete = {"result": {"data": [{"turnId": TURN_ID, "item": final_item(text) | {"phase": None}}],
                            "nextCursor": None}}
    transient = {"temporary-rpc-error": [_RETRYABLE], "not-yet-visible": [empty], "incomplete-item": [incomplete],
                 "repeated-list-failures": [_RETRYABLE, _RETRYABLE]}.get(first_read, [])
    if first_read in ("not-yet-visible", "incomplete-item"):
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]]),
            {"recv": item_query(), "capture_id": "initial-page"}, {"send": transient[0], "reply_to": "initial-page"}], connection=2)
        intermediate = serve_codex(lab)
        lab.peers.wait_for("codex", lambda row: row["event"] == "exit", connection=2, timeout=7)
        page = intermediate.call("result", task_id=original["task_id"], turn_id=original["turn_id"])
        assert not page["final"] and ref(page) == ref(original)
        assert intermediate.close() == 0
        connection, transient = 3, []
    else:
        connection = 2
    final_connection = connection + len(transient)
    for index, reply in enumerate([*transient, final_page(text)], start=connection):
        lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]]),
                                {"recv": item_query(), "capture_id": "original-page"},
                                {"send": reply, "reply_to": "original-page"}], connection=index)
    reader = serve_codex(lab)
    lab.peers.wait_for("codex", lambda row: row["event"] == "send" and row.get("message", {}).get("result", {}).get("data"),
                       connection=final_connection, timeout=15)
    final = delivered_answer(reader, receipt, text)
    assert final["terminal_basis"] == original["terminal_basis"] and ref(final) == ref(original)
    for index in range(connection, final_connection + 1):
        assert len(scoped_item_reads(lab, index)) == 1
        assert not lab.peers.received("codex", connection=index, method="turn/start")
    assert reader.close() == 0


def test_live_read_only_observer_retries_another_turn_and_public_queries_wake_it(lab):
    one, two = "The first verified answer", "The next original answer after recovery"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab, one),
                            {"gate": "retire-original-writer"}, {"exit": 0}])
    plan_codex_resume(lab, [*turn_steps(turn_id=SECOND_TURN), terminal_frame(terminal_turn(SECOND_TURN)),
                           {"recv": item_query(SECOND_TURN)}, {"gate": "second-answer-held"}])
    writer = serve_codex(lab)
    first = delivered_answer(writer, accepted(writer.dispatch("codex"), "codex"), one)
    digest = preserved_answer(writer, first, one)
    lab.peers.release("codex", "retire-original-writer")
    retired(lab, writer, first["task_id"])
    receipt = accepted(writer.call("followup", task_id=first["task_id"], request_key="second", instruction="next round"), "codex")
    original = head_when(writer, receipt, lambda row: row["prompt_terminal"])
    assert not original["final"]
    assert writer.close() == 0
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn(), terminal_turn(SECOND_TURN)]]),
        {"recv": item_query(SECOND_TURN), "capture_id": "held-page"}, {"gate": "reader-gate"},
        {"send": _RETRYABLE, "reply_to": "held-page"}],
        connection=3)
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn(), terminal_turn(SECOND_TURN)]]),
        {"recv": item_query(SECOND_TURN), "capture_id": "retry"}, {"send": final_page(two, SECOND_TURN), "reply_to": "retry"}],
        connection=4)
    reader = serve_codex(lab)
    lab.peers.wait_gate("codex", "reader-gate", connection=3)
    [missing] = reader.call("wait", tasks=[ref(original)], seconds=0)["completed"]
    assert ref(missing) == ref(original) and not missing["final"]
    assert not reader.call("status", task_id=original["task_id"])["final"]
    assert preserved_answer(reader, first, one) == digest
    lab.peers.release("codex", "reader-gate", connection=3)
    head = delivered_answer(reader, receipt, two, native_turn=SECOND_TURN)
    assert ref(head) == ref(original) and preserved_answer(reader, first, one) == digest
    for connection in (3, 4):
        assert len(scoped_item_reads(lab, connection, SECOND_TURN)) == 1 and not scoped_item_reads(lab, connection)
        assert not lab.peers.received("codex", connection=connection, method="turn/start")
    assert reader.close() == 0


@pytest.mark.parametrize("fail_once", [False, True], ids=["normal", "local-receipt-failure"])
def test_writer_services_both_turns_after_a_recoverable_receipt_error(lab, fail_once):
    marker = lab.directory / "receipt-failure"
    old, new = "Old completed answer", "New completed answer"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab, old),
                            {"gate": "retire-old"}, {"exit": 0}])
    plan_codex_resume(lab, [*turn_steps(turn_id=SECOND_TURN), *finish_turn(lab, new, turn_id=SECOND_TURN)])
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.tasks.modeb_controller import ModeBController

        emit = ModeBController.codex_event
        marker = Path({str(marker)!r})

        def fail(self, event):
            if ({fail_once!r} and event.get("kind") == "write_receipt" and event.get("method") == "turn/start"
                    and event.get("write_status") == "written" and self.original is not None
                    and self.original.prompt_seq == 2 and not marker.exists()):
                marker.touch()
                raise OSError("offline one-time failure persisting the second turn receipt")
            return emit(self, event)

        ModeBController.codex_event = fail
    """)
    writer = serve_codex(lab, env=env)
    first = delivered_answer(writer, accepted(writer.dispatch("codex"), "codex"), old)
    digest = preserved_answer(writer, first, old)
    lab.peers.release("codex", "retire-old")
    retired(lab, writer, first["task_id"])
    second = accepted(writer.call("followup", task_id=first["task_id"], request_key="followup-with-old-answer",
                                  instruction="Next turn"), "codex")
    head = delivered_answer(writer, second, new, native_turn=SECOND_TURN)
    assert head["turn_id"] != first["turn_id"] and head["write_status"] == "written"
    assert marker.exists() is fail_once and preserved_answer(writer, first, old) == digest
    assert len(lab.peers.received("codex", connection=2, method="turn/start")) == 1
    assert writer.close() == 0


def test_restart_preserves_original_answer_evidence(lab):
    text = "Text confirmed by the original writer"
    final = final_item(text)
    progress = final_item("Earlier progress") | {"id": "earlier-progress", "phase": "commentary"}
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *history_steps(lab.workspace, items={TURN_ID: [[progress | {"phase": None}, final]]}),
                            *completed_steps(text=text)])
    first = serve_codex(lab)
    receipt = accepted(first.dispatch("codex"), "codex")
    original = head_when(first, receipt, lambda h: h["answer_attribution"].get("reason") == "native_answer_phase_or_text_unknown")
    assert original["prompt_terminal"] and not original["final"]
    assert first.close() == 0
    lab.peers.plan("codex", [*initialize_steps(), *history_steps(lab.workspace, turns=[[terminal_turn()]],
                            items={TURN_ID: [[progress, final]]})], connection=2)
    reader = serve_codex(lab)
    delivered = delivered_answer(reader, receipt, text)
    assert ref(delivered) == ref(original) and delivered["terminal_basis"] == original["terminal_basis"]
    native = selected_turn(reader, delivered)
    assert native["native_turn_id"] == TURN_ID and native["connection_id"] == selected_turn(reader, original)["connection_id"]
    assert len(scoped_item_reads(lab, 2)) == 1
    assert not lab.peers.received("codex", connection=2, method="turn/start") and reader.close() == 0
