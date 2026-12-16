"""Verify Antigravity's subscription constraints on a fresh mode-b/1 root."""

import json
import shlex
from uuid import uuid4

import pytest

from chancery.hosts.modeb_watch import _bind
from chancery.state.modeb_store import AuditCall, ModeBError, Subscription
from tests.contract.mcp_cases import accepted, db_read, eventually, ref
from tests.peers.codex_frames import terminal_turn, turn_steps
from tests.unit.codex_service_cases import final_page, head_when, item_query, opening, serve_codex, terminal_frame
from tests.unit.test_modeb_hosts import _reserve, state as state
from tests.unit.test_modeb_watch import ENV, OWNER, _pending_ticket


@pytest.mark.parametrize(("level", "channel"), [("ticket_only", "event_wake"), ("pending", "scheduled_check")])
def test_fresh_root_agy_does_not_allow_weak_or_scheduled_bindings(state, level, channel):
    original = _reserve(state, f"{level}-{channel}")
    origin = uuid4().hex
    with state.write() as tx:
        tx.insert_call_audit(AuditCall(origin, "origin", "dispatch", ref=original, identity={"host": "agy"}))
    with pytest.raises(ModeBError, match="binding"):
        with state.write() as tx:
            state.notification_store.subscribe(tx, Subscription(
                original, origin, "origin", "agy", "recipient", level, channel=channel,
            ))
    ticket = _pending_ticket(state, original, "agy")
    assert _bind(state, ticket, "", ENV) is None
    with state.read() as db:
        assert tuple(db.execute("SELECT host,state,level FROM subscription WHERE ticket=?", (ticket,)).fetchone()) == (
            "agy", "pending_binding", "pending",
        )


def test_closed_conversation_cannot_block_a_new_verified_claim(state, monkeypatch):
    monkeypatch.setattr("chancery.hosts.agy.native_owner", lambda: OWNER)
    original = _reserve(state, "different-conversations")
    with state.leases.try_acquire("host", "agy-origin:origin") as origin:
        old = _pending_ticket(state, original, "agy", origin)
        binding, _ = _bind(state, old, "proof", ENV)
        assert binding["level"] == "session"
        with state.write() as tx:
            tx._db.execute("UPDATE subscription SET state='closed' WHERE ticket=?", (old,))
        new = _pending_ticket(state, original, "agy", origin)
        updated, _ = _bind(state, new, "proof", {"ANTIGRAVITY_CONVERSATION_ID": "new-conversation"})
        assert (updated["state"], updated["session"]) == ("active", "new-conversation")
        assert _bind(state, old, "proof", ENV)[0]["state"] == "closed"


def test_deferred_codex_answer_keeps_the_watch_and_subscription_open(lab, enable_agy):
    text = "原轮的已验证答复。"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), terminal_frame(terminal_turn()),
                            {"recv": item_query(), "capture_id": "answer"}, {"gate": "before-answer"},
                            {"send": final_page(text), "reply_to": "answer"}])
    env = {"ANTIGRAVITY_CONVERSATION_ID": "deferred-codex-answer"}
    owner = serve_codex(lab, "--caller-family", "agy", client_name="antigravity-client", env=env)
    dispatch = accepted(owner.dispatch("codex"), "codex")
    notice = dispatch["notification"]
    assert notice["host"] == "agy" and notice["mode"] == "event_wake"
    ticket = notice["ticket"]
    command = shlex.split(notice["host_action"]["arguments"]["CommandLine"])
    child = lab.start(*command, env=env)

    def subscription():
        return db_read(lab, "SELECT state FROM subscription WHERE ticket=?", (ticket,))

    try:
        lab.peers.wait_gate("codex", "before-answer")
        pending = head_when(owner, dispatch, lambda head: head["prompt_terminal"])
        assert pending["answer_pending"] and pending["final"] is False
        eventually(lambda: db_read(lab, "SELECT 1 FROM state_meta WHERE ns='host' AND k=?",
                                  (f"wait/agy-watch.{ticket}",)), bool)
        assert subscription() == [("active",)] and child.poll() is None
        assert db_read(lab, "SELECT event_key FROM delivery WHERE state='event'") == []
    finally:
        lab.peers.release("codex", "before-answer")
    raw, stderr = child.communicate(timeout=10)
    assert child.returncode == 0 and not stderr and raw.endswith(b"\n") and raw.count(b"\n") == 1
    event = json.loads(raw)
    assert event["event"] == "completed" and event["ref"] == ref(pending)
    assert event["prompt_terminal"] and event["final"]
    read = event["read"]
    settled = owner.call(read["tool"], **read["arguments"])
    assert settled["ref"] == ref(pending) and settled["final"]
    eventually(subscription, lambda rows: rows == [("closed",)])
    answer = owner.call("result", task_id=pending["task_id"], turn_id=pending["turn_id"])
    assert answer["text"] == text and answer["eof"]
