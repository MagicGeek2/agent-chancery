"""§6.2 activity, acknowledged/refused/unknown writes, and original answers."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3
from textwrap import dedent

import pytest

from chancery.hosts.events import candidates
from chancery.state import State
from chancery.tasks.records import task_row
from chancery.usage.report import task_usage
from tests.contract.mcp_cases import accepted, db_read, details, eventually, field_values, pages, ref, refused, retired
from tests.contract.v024_cases import connect, paused_startup_recovery
from tests.contract.v024_codex_cases import (
    SECOND_TURN, active_turn, begin_codex, codex_answer, codex_record, final_item, final_turn, opening,
)
from tests.contract.v024_faults import NativeTrace
from tests.contract.v025_cases import discover
from tests.peers.codex_frames import (
    THREAD_ID, TURN_ID, agent_message_steps, captured_parameter, frame, history_steps,
    initialize_steps, plan_codex_resume, steer_steps, terminal_turn, turn_steps, user_item, user_message_step,
)
from tests.unit.codex_service_cases import child_probe, hold_answer_until_receive


EARLY = "First completed answer before the insertion."
LATE = "Final answer incorporating synthetic-steer-marker."
INSTRUCTION = "Include synthetic-steer-marker."


def arguments(launch, key="original-request"):
    return {"task_id": launch["task_id"], "instruction": INSTRUCTION, "request_key": key}


def public_state(mcp, launch, steer, expected):
    def get_entry():
        body = mcp.call("status", task_id=launch["task_id"])
        return next((row for row in body.get("steers", []) if row["steer_id"] == steer["steer_id"]), {})

    return eventually(get_entry, lambda item: item.get("state") == expected)


def short_steer_receipt(lab, reply):
    source = dedent("""\
        from chancery.tasks.codex import CodexDriver

        original = CodexDriver._call

        def call(self, method, *args, **kwargs):
            if method != "turn/steer":
                return original(self, method, *args, **kwargs)
            previous, self._rpc_timeout = self._rpc_timeout, 0.2
            try:
                return original(self, method, *args, **kwargs)
            finally:
                self._rpc_timeout = previous

        CodexDriver._call = call
    """)
    return child_probe(lab, source + hold_answer_until_receive(reply), name="steer-receipt-timeout")


def test_added_steer_tool_public_shape(lab):
    mcp = connect(lab)
    tool = discover(mcp, "steer")
    schema = tool["inputSchema"]
    assert schema["type"] == "object"
    assert set(schema["required"]) == {"task_id", "instruction", "request_key"}
    assert all(schema["properties"][key]["type"] == "string" for key in schema["required"])
    assert tool["description"].strip()


def test_accepted_steer_after_early_answer_is_confirmed_and_selects_later_answer(lab):
    binary = lab.directory / "codex-for-steering"
    peer = Path(__file__).resolve().parents[1] / "peers" / "codex"
    binary.symlink_to(peer)
    probed = lab.cli("agents", "probe", "--state-dir", lab.root, "--codex-binary", binary)
    assert probed.returncode == 0, probed.stderr
    mcp = connect(lab, "--codex-binary", binary, "--codex-home", lab.env["CODEX_HOME"])
    discover(mcp, "steer")
    client_marker = captured_parameter("steer-client-id")
    early, late = final_item(EARLY), final_item(LATE)
    early["id"], late["id"] = "first-final", "later-final"
    inserted = user_item(client_marker, text=INSTRUCTION, item_id="offline-inserted")
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(),
        *agent_message_steps(text=EARLY, item_id=early["id"]), {"gate": "before-steer"},
        *steer_steps(INSTRUCTION, before_reply="steer-on-wire"), {"gate": "before-insertion-item"},
        user_message_step(client_marker, text=INSTRUCTION, item_id=inserted["id"]),
        *agent_message_steps(text=LATE, item_id=late["id"]),
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [
            [early], [inserted], [late],
        ]}),
        {"send": frame("thread-idle")}, {"send": frame("turn-completed")},
    ])
    plan_codex_resume(lab, [
        *turn_steps(turn_id=SECOND_TURN, label="after-steer"),
        *final_turn(lab, turn_id=SECOND_TURN, text="Later native round", prior_turns=([terminal_turn()],)),
    ])
    launch, _ = begin_codex(mcp, lab, key="original-request")
    lab.peers.wait_gate("codex", "before-steer")
    live = active_turn(mcp, launch)
    args = arguments(launch)
    refused(mcp.call("followup", **args), "operation_unsettled")
    binary.unlink()
    lab.peers.release("codex", "before-steer")
    pending = mcp.begin_call("steer", **args)
    lab.peers.wait_gate("codex", "steer-on-wire")
    [outbound] = lab.peers.received("codex", method="turn/steer")
    [recorded] = db_read(lab, """SELECT operation_id,turn_id,native_turn_id,client_user_message_id FROM v025_steer
                                WHERE request_key=?""", (args["request_key"],))
    assert recorded == (launch["operation_id"], live["turn_id"], TURN_ID,
                        outbound["params"]["clientUserMessageId"])
    lab.peers.release("codex", "steer-on-wire")
    sent = mcp.receive_call(pending)
    assert sent["state"] == "accepted" and sent["replayed"] is False, sent
    assert sent["turn_id"] == live["turn_id"] != TURN_ID
    assert sent["request_key"] == args["request_key"] and sent["task_id"] == args["task_id"]
    public_state(mcp, launch, sent, "accepted")
    refused(mcp.call("steer", **(args | {"instruction": "changed instruction"})), "request_key_conflict")
    lab.peers.release("codex", "before-insertion-item")
    done = codex_answer(mcp, launch, LATE, limit=7)
    [(saved_answer,)] = db_read(lab, """
        SELECT json_extract(payload,'$.native_record_ref') FROM codex_evidence
        WHERE turn_id=? AND kind='answer' AND json_extract(payload,'$.text')=?
    """, (done["turn_id"], LATE))
    record = codex_record(lab, done, json.loads(saved_answer))
    assert record["method"] == "thread/items/list"
    [answer] = record["frame"]["result"]["data"]
    assert answer["turnId"] == TURN_ID
    assert (answer["item"]["id"], answer["item"]["text"]) == (late["id"], LATE)
    public_state(mcp, launch, sent, "in_turn")
    actions = details(mcp, launch["task_id"], "actions", limit=71)
    assert sent["steer_id"] in field_values(actions, "steer_id")
    assert EARLY in json.dumps(actions) or early["id"] in json.dumps(actions)
    original_actions = details(mcp, launch["task_id"], "actions")
    assert [row["state"] for row in original_actions["steers"]] == ["in_turn"]
    [earlier_answer] = original_actions["earlier_final_answers"]
    assert earlier_answer["item_id"] == early["id"] and earlier_answer["text"] == EARLY
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    [wire] = lab.peers.received("codex", method="turn/steer")
    assert wire["params"]["expectedTurnId"] == TURN_ID and wire["params"]["threadId"] == THREAD_ID

    repeat = mcp.call("steer", **args)
    assert repeat == {**sent, "state": "in_turn", "replayed": True,
                      "message": "A matching user message was recorded in the original Codex turn."}
    assert repeat["turn_id"] == done["turn_id"]
    error = mcp.call("steer", **(args | {"request_key": "after-terminal"}))
    refused(error, "turn_not_active")
    assert error["hint"] == "followup"
    assert len(details(mcp, launch["task_id"], "actions")["steers"]) == 1
    # Restore the launcher only for the new cold followup.
    binary.symlink_to(peer)
    retired(lab, mcp, done["task_id"])
    continued = accepted(mcp.call("followup", **args), "codex")
    advanced = codex_answer(mcp, continued, "Later native round", turn_id=SECOND_TURN)
    assert advanced["turn_id"] != done["turn_id"]
    still_original = mcp.call("steer", **args)
    assert still_original["replayed"] and still_original["turn_id"] == done["turn_id"]
    conflict = mcp.call("steer", **(args | {"instruction": "changed instruction"}))
    refused(conflict, "request_key_conflict")
    assert ref(conflict) == ref(done) and conflict["request_key"] == args["request_key"]
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    assert lab.peers.received("codex", connection=2, method="thread/resume")[0]["params"]["threadId"] == THREAD_ID
    assert len(lab.peers.received("codex", connection=2, method="turn/start")) == 1
    assert not lab.peers.received("codex", connection=2, method="turn/steer")


@pytest.mark.parametrize(("reply_state", "late_reply", "layout", "restart"), [
    ("accepted", False, "split", False),
    ("accepted", True, "split", False),
    ("send_unknown", False, "split", False),
    ("send_unknown", True, "split", False),
    ("rejected", False, "split", False),
    ("rejected", True, "split", False),
    ("rejected", False, "one-after", False),
    ("rejected", True, "one-after", False),
    ("rejected", False, "one-before", False),
    ("rejected", True, "one-before", False),
    ("rejected", False, "both-before", False),
    ("rejected", True, "both-before", False),
    pytest.param("rejected", True, "split", True, id="reconcile-old-published-selection-after-restart"),
])
def test_steer_reply_and_original_history_order(lab, reply_state, late_reply, layout, restart):
    early, late = final_item(EARLY), final_item(LATE)
    early["id"], late["id"] = "early-final", "late-final"
    inserted = user_item(captured_parameter("steer-client-id"), text=INSTRUCTION)
    items = {
        "split": [early, inserted, late], "one-after": [inserted, late],
        "one-before": [early, inserted], "both-before": [early, late, inserted],
    }[layout]
    error = {"send_unknown": "Internal error", "rejected": "no active turn to steer"}.get(reply_state)
    write, reply = steer_steps(INSTRUCTION, rejection=error)
    if reply_state == "send_unknown":
        reply["send"]["error"]["code"] = -32603
    mcp = connect(lab, codex=True, env=short_steer_receipt(lab, reply["send"]) if late_reply else None)
    terminal = frame("turn-completed")
    terminal["params"]["turn"]["items"] = items
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "active"}, write,
        *([] if late_reply else [reply]), {"gate": "before-history"},
        *history_steps(lab.workspace, turns=[[terminal_turn()]], items={TURN_ID: [[item] for item in items]}),
        {"send": terminal}, *([{"gate": "late-reply"}, reply] if late_reply else []),
    ])
    launch, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "active")
    original = active_turn(mcp, launch)
    lab.peers.release("codex", "active")
    args = arguments(launch)
    first = mcp.call("steer", **args)
    assert first["state"] == ("send_unknown" if late_reply else reply_state)
    assert first["turn_id"] == original["turn_id"] and not first["replayed"]
    lab.peers.release("codex", "before-history")
    scope = {"task_id": launch["task_id"], "turn_id": original["turn_id"]}

    def answer_result(text, reason, *, unseparated=False):
        # Fetch both public views once the original history has been projected.
        status = mcp.call("status", task_id=launch["task_id"])
        page, answer = pages(mcp, "result", limit=7, **scope)
        assert ref(status) == ref(page) == ref(original)
        assert status["prompt_terminal"] and status["terminal_kind"] == "native_stop"
        assert status["state"] == page["state"] == "completed"
        assert status["final"] is page["final"] is (text is not None and not unseparated)
        assert answer == (text or "") and status["answer_characters"] == len(answer)
        assert status.get("answer_attribution") == page.get("answer_attribution")
        if reason is not None:
            attribution = page["answer_attribution"]
            assert attribution["state"] == ("unseparated" if unseparated else "unknown")
            assert attribution["reason"] == reason
            assert attribution.get("complete", False) is unseparated and not attribution.get("final_separated", False)
        return page

    if late_reply:
        lab.peers.wait_gate("codex", "late-reply")
        entry = public_state(mcp, launch, first, "in_turn")
        assert "evidence_conflict" not in entry
        if layout in ("split", "one-after"):
            codex_answer(mcp, launch, LATE, limit=7)
            previous = answer_result(LATE, None)
        else:
            eventually(lambda: mcp.call("result", **scope), lambda row: row.get("answer_attribution", {}).get(
                "reason") == "native_final_answer_missing")
            readable = "\n\n".join(item["text"] for item in items if item["type"] == "agentMessage")
            previous = answer_result(readable, "native_final_answer_missing", unseparated=True)
        if restart:
            original_key = (scope["turn_id"],)
            [published] = db_read(lab, """
                SELECT json_remove(outcome_json,'$.steer_fallback_ref'),answer_characters,answer_sha256
                FROM codex_task_turn WHERE turn_id=?
            """, original_key)
            chunks = db_read(lab, "SELECT * FROM codex_answer_chunk WHERE turn_id=?", original_key)
        lab.peers.release("codex", "late-reply")

    def steer_action():
        [action] = details(mcp, launch["task_id"], "actions")["steers"]
        return action

    conflict = reply_state == "rejected"
    action = eventually(steer_action, lambda row: row["state"] == "in_turn" and any(
        proof["kind"] == "rpc_reply" for proof in row["evidence"]))
    for kind, method in (("rpc_reply", "turn/steer"), ("history_item", "thread/items/list")):
        proof = next(proof for proof in action["evidence"] if proof["kind"] == kind)
        assert codex_record(lab, original, proof["native_record_ref"])["method"] == method
    replay = mcp.call("steer", **args)
    assert replay["state"] == "in_turn" and replay["replayed"] and replay["turn_id"] == scope["turn_id"]
    assert action.get("evidence_conflict", False) is replay.get("evidence_conflict", False) is conflict
    if restart:
        assert mcp.close() == 0
        # Restore the pre-F9 answer projection only. Keep the original native
        # pages and delayed RPC receipt intact, with no peer for a new read.
        with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
            db.execute("UPDATE codex_task_turn SET outcome_json=?,answer_characters=?,answer_sha256=? WHERE turn_id=?",
                       (*published, *original_key))
            db.executemany("INSERT OR REPLACE INTO codex_answer_chunk VALUES(?,?,?,?)", chunks)
        with paused_startup_recovery(lab) as (env, paused):
            mcp = connect(lab, codex=True, env=env)
            paused()
            # Neither consumer may rely on an earlier MCP read to repair the projection.
            with closing(State(lab.root)) as state, state.read() as db:
                [reminder] = [item for key, _, item in candidates(db, {**ref(original), "provider": "codex"})
                              if key == "completed"]
                [usage] = task_usage(db, state.store, task_row(db, scope["task_id"]), scope["turn_id"])["turns"]
                for view in (reminder, usage):
                    assert view["final"] is False
                    assert view["answer_attribution"]["reason"] == "native_final_answer_ambiguous"
                    assert view["business_outcome"]["state"] == "unknown"
            assert mcp.call("result", **scope)["final"] is False
            answer_result(None, "native_final_answer_ambiguous")
            assert mcp.call("steer", **args) == replay
            assert steer_action() == action

    text = {"one-before": EARLY, "one-after": LATE}.get(layout) if conflict else LATE
    reason = "native_final_answer_ambiguous" if text is None else None
    unseparated = reason is not None and not restart
    if unseparated:
        text = "\n\n".join(item["text"] for item in items if item["type"] == "agentMessage")
    if not late_reply:
        eventually(lambda: mcp.call("result", **scope), lambda row: row["final"] or "answer_attribution" in row)
    current = answer_result(text, reason, unseparated=unseparated)
    if late_reply and previous["snapshot_sha256"] != current["snapshot_sha256"]:
        stale_page = mcp.call("result", offset=previous["next_offset"],
                              snapshot_sha256=previous["snapshot_sha256"], **scope)
        assert stale_page["code"] == "snapshot_changed"
    if late_reply and layout == "split":
        [earlier] = details(mcp, launch["task_id"], "actions")["earlier_final_answers"]
        assert earlier["turn_id"] == scope["turn_id"] and earlier["text"] == EARLY
        [(saved_answer,)] = db_read(lab, """
            SELECT json_extract(payload,'$.native_record_ref') FROM codex_evidence
            WHERE turn_id=? AND kind='answer' AND json_extract(payload,'$.text')=?
        """, (scope["turn_id"], LATE))
        final_record = codex_record(lab, original, json.loads(saved_answer))
        assert final_record["frame"]["result"]["data"][0]["item"]["text"] == LATE
    reads = lab.peers.received("codex", method="thread/items/list")
    assert all(row["params"]["turnId"] == TURN_ID for row in reads)
    assert any(row["params"].get("cursor") for row in reads)
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    assert len(lab.peers.received("codex", method="turn/start")) == 1
    if restart:
        assert not lab.peers.received("codex", connection=2)


def test_steer_unproven_native_turn_does_not_reserve_key_or_suggest_early_followup(lab):
    mcp = connect(lab, codex=True)
    discover(mcp, "steer")
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(before_reply="before-turn-rpc-reply"), {"gate": "native-turn-active"},
        *steer_steps(INSTRUCTION),
    ])
    launch, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "before-turn-rpc-reply")
    args = arguments(launch, "can-use-after-proof")
    refusal = mcp.call("steer", **args)
    refused(refusal, "turn_not_active")
    assert "followup" not in json.dumps(refusal).lower()
    assert not lab.peers.received("codex", method="turn/steer")
    assert db_read(lab, "SELECT steer_id FROM v025_steer WHERE request_key=?", (args["request_key"],)) == []
    lab.peers.release("codex", "before-turn-rpc-reply")
    lab.peers.wait_gate("codex", "native-turn-active")
    active_turn(mcp, launch)
    lab.peers.release("codex", "native-turn-active")
    reply = mcp.call("steer", **args)
    assert reply["state"] == "accepted" and reply["replayed"] is False
    assert len(lab.peers.received("codex", method="turn/steer")) == 1


@pytest.mark.parametrize("fault", ("rejected", "not-written"))
def test_steer_distinguishes_native_refusal_and_zero_byte_write(lab, fault):
    trace = None
    if fault == "not-written":
        trace = NativeTrace(lab, write={"provider": "codex", "match": {"method": "turn/steer"}, "mode": "zero"})
    mcp = connect(lab, codex=True, env=trace.env if trace else None)
    discover(mcp, "steer")
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "active"},
        *([] if trace else steer_steps(INSTRUCTION, rejection="no active turn to steer")),
    ])
    launch, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "active")
    original = active_turn(mcp, launch)
    lab.peers.release("codex", "active")
    pending = mcp.begin_call("steer", **arguments(launch))
    if trace:
        trace.wait("before-write")
        trace.release("before-write")
    result = mcp.receive_call(pending)
    assert result["state"] == ("not_written" if trace else "rejected"), result
    assert ref(result) == ref(original)
    assert result["message"] == ("The steering request did not reach Codex." if trace
                                 else "Codex explicitly rejected the steering request.")
    assert len(lab.peers.received("codex", method="turn/steer")) == (0 if trace else 1)
    repeat = mcp.call("steer", **arguments(launch))
    assert repeat == {**result, "replayed": True}


@pytest.mark.parametrize(("code", "message", "item", "conflict"), [
    (-32603, "Internal error", True, False),
    (-31999, "Unrecognized native failure", True, False),
    (-32603, "Internal error", False, False),
    (-31999, "Unrecognized native failure", False, False),
    (-32600, f"expected active turn id {TURN_ID} but found {SECOND_TURN}", True, True),
])
def test_steer_error_and_original_turn_evidence(lab, code, message, item, conflict):
    client_id = captured_parameter("steer-client-id")
    user = user_message_step(client_id, text=INSTRUCTION)
    env = child_probe(lab, hold_answer_until_receive({
        "method": user["send"]["method"], "params": {"item": {"id": user["send"]["params"]["item"]["id"]}},
    })) if conflict else None
    mcp = connect(lab, codex=True, env=env)
    steps = steer_steps(INSTRUCTION, rejection=message)
    steps[-1]["send"]["error"]["code"] = code
    # R-01 sent the item immediately after the internal-error reply.
    after_error = [] if code == -32603 and item else [{"gate": "after-error"}]
    insert = [user] if item and not conflict else []
    pages = [[user["send"]["params"]["item"]], [final_item(LATE)]] if insert else None
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "active"},
        *steps, *after_error, *insert,
        *final_turn(lab, text=LATE, history=pages),
        *([{"gate": "terminal-before-item"}, user] if conflict else []),
    ])
    launch, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "active")
    original = active_turn(mcp, launch)
    lab.peers.release("codex", "active")
    args = arguments(launch)
    first = mcp.call("steer", **args)
    if conflict:
        assert first["state"] == "rejected" and "explicitly rejected" in first["message"]
    elif first["state"] == "send_unknown":
        assert "unconfirmed" in first["message"] and "without resending" in first["message"]
    else:
        assert not after_error and first["state"] == "in_turn"
    if after_error:
        lab.peers.release("codex", "after-error")
    done = codex_answer(mcp, launch, LATE)
    if conflict:
        lab.peers.release("codex", "terminal-before-item")
    expected = "in_turn" if item else "send_unknown"
    status = public_state(mcp, launch, first, expected)
    replay = mcp.call("steer", **args)
    [action] = details(mcp, launch["task_id"], "actions")["steers"]
    assert replay["replayed"] and replay["turn_id"] == original["turn_id"] == done["turn_id"]
    assert all(view["steer_id"] == first["steer_id"] and view["state"] == expected
               and view.get("evidence_conflict", False) is conflict
               and view["message"] == status["message"] for view in (action, replay))
    if conflict:
        assert "conflicting evidence" in status["message"] and "Do not resend" in status["message"]
    elif item:
        assert "matching user message" in status["message"]
    else:
        assert "unconfirmed" in status["message"] and "without resending" in status["message"]
        assert any(proof["kind"] == "terminal_history_checked" for proof in action["evidence"])
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    assert len(lab.peers.received("codex", method="turn/start")) == 1


@pytest.mark.parametrize(("explicit", "measure_writer"), [(True, False), (False, False), (False, True)],
                         ids=("explicit", "unknown", "concurrent-writer"))
def test_pre_fix_rejection_is_reconciled_from_its_saved_receipt_after_restart(lab, explicit, measure_writer):
    mcp = connect(lab, codex=True)
    message = "no active turn to steer" if explicit else "Internal error"
    steer = steer_steps(INSTRUCTION, rejection=message)
    steer[-1]["send"]["error"]["code"] = -32600 if explicit else -32603
    client_id = captured_parameter("steer-client-id")
    added = user_message_step(client_id, text=INSTRUCTION)
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "active"},
        *steer, {"gate": "after-error"}, added,
        *final_turn(lab, text=LATE, history=[[added["send"]["params"]["item"]], [final_item(LATE)]]),
    ])
    launch, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "active")
    active_turn(mcp, launch)
    lab.peers.release("codex", "active")
    first = mcp.call("steer", **arguments(launch))
    lab.peers.release("codex", "after-error")
    codex_answer(mcp, launch, LATE)
    assert mcp.close() == 0
    # Reproduce the previous candidate's projection while keeping real peer
    # evidence and its durable request key intact.
    with closing(sqlite3.connect(lab.root / "store/state.sqlite3")) as db, db:
        [saved] = db.execute("SELECT evidence_json FROM v025_steer WHERE steer_id=?", (first["steer_id"],)).fetchone()
        proofs = json.loads(saved)
        for proof in proofs:
            if proof["kind"] == "rpc_reply":
                proof.pop("rejection", None)
                proof["state"] = "rejected"
            if proof["kind"] in {"native_item", "history_item"}:
                proof["conflict"] = True
        db.execute("UPDATE v025_steer SET state='rejected',evidence_json=? WHERE steer_id=?",
                   (json.dumps(proofs), first["steer_id"]))
    with paused_startup_recovery(lab) as (env, paused):
        if measure_writer:
            checking = lab.directory / "checking-original-receipt"
            proceed = lab.directory / "finish-original-receipt"
            probe = Path(env["PYTHONPATH"]) / "sitecustomize.py"
            with probe.open("a", encoding="utf-8") as out:
                out.write(dedent(f"""

                    from chancery.tasks import codex_steering

                    reconcile = codex_steering._reconciled_legacy_evidence

                    def delay_proof(db, *args):
                        entered = Path({str(checking)!r})
                        if not entered.exists():
                            entered.touch()
                            until = monotonic() + 10
                            while not Path({str(proceed)!r}).exists():
                                assert monotonic() < until, "the test never released the saved receipt"
                                sleep(0.01)
                        return reconcile(db, *args)

                    codex_steering._reconciled_legacy_evidence = delay_proof
                """))
        recovered = connect(lab, codex=True, env=env)
        paused()
        rpc_id = recovered.begin_call("steer", **arguments(launch))
        if measure_writer:
            try:
                eventually(checking.exists, bool, timeout=4)
                with closing(sqlite3.connect(lab.root / "store/state.sqlite3", timeout=0)) as sibling:
                    sibling.execute("BEGIN IMMEDIATE")
                    sibling.rollback()
                print("Another writer acquired SQLite while the saved steering receipt was being checked.")
            finally:
                proceed.touch()
        repeated = recovered.receive_call(rpc_id)
        assert repeated["state"] == "in_turn" and repeated["replayed"]
        assert repeated["steer_id"] == first["steer_id"] and repeated["turn_id"] == first["turn_id"]
        assert repeated.get("evidence_conflict", False) is explicit
        assert ("conflicting evidence" if explicit else "matching user message") in repeated["message"]
        [action] = details(recovered, first["task_id"], "actions")["steers"]
        assert action["state"] == "in_turn" and action.get("evidence_conflict", False) is explicit
    assert len(lab.peers.received("codex", method="turn/steer")) == 1


@pytest.mark.parametrize("matches", (True, False))
def test_lost_steer_ack_checks_paginated_original_history_without_replay(lab, matches):
    mcp = connect(lab, codex=True)
    discover(mcp, "steer")
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "active"},
        *steer_steps(INSTRUCTION, before_reply="written", disconnect=True),
    ])
    launch, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "active")
    active = active_turn(mcp, launch)
    lab.peers.release("codex", "active")
    pending = mcp.begin_call("steer", **arguments(launch))
    lab.peers.wait_gate("codex", "written")
    [write] = lab.peers.received("codex", method="turn/steer")
    client_id = write["params"]["clientUserMessageId"]
    terminal = terminal_turn()
    inserted = user_item(client_id if matches else "other-client-id", text=INSTRUCTION)
    lab.peers.plan("codex", [
        *initialize_steps(), {"gate": "restore-history"},
        *history_steps(lab.workspace, turns=[[terminal]],
                       items={TURN_ID: [[final_item(EARLY)], [inserted]]}),
    ], connection=2)
    lab.peers.release("codex", "written")
    uncertain = mcp.receive_call(pending)
    assert uncertain["state"] == "send_unknown", uncertain
    assert uncertain["turn_id"] == active["turn_id"]
    lab.peers.release("codex", "restore-history", connection=2)

    def check_original():
        mcp.call("wait", tasks=[{"task_id": launch["task_id"], "turn_id": active["turn_id"]}], seconds=0.1)
        return mcp.call("steer", **arguments(launch))

    expected = "in_turn" if matches else "send_unknown"
    checked = eventually(
        check_original,
        lambda value: value.get("state") == expected
        and len(lab.peers.received("codex", connection=2, method="thread/items/list")) >= 2,
        timeout=8,
    )
    assert checked["replayed"] and checked["steer_id"] == uncertain["steer_id"]
    reads = lab.peers.received("codex", connection=2, method="thread/items/list")
    assert all(row["params"]["turnId"] == TURN_ID for row in reads)
    assert any(row["params"].get("cursor") for row in reads)
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    assert not lab.peers.received("codex", connection=2, method="turn/steer")
