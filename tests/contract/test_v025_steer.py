"""§6.2 activity, acknowledged/refused/unknown writes, and original answers."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from textwrap import dedent

import pytest

from tests.contract.mcp_cases import accepted, db_read, details, eventually, pages, ref, refused
from tests.contract.v024_cases import connect, leave_original_process_unverified
from tests.contract.v024_codex_cases import (
    SECOND_TURN, active_turn, begin_codex, codex_answer, codex_head, final_item, final_turn, opening,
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
    reply = eventually(lambda: mcp.call("steer", **arguments(launch, steer["request_key"])),
                       lambda item: item.get("state") == expected)
    assert reply["replayed"] and reply["steer_id"] == steer["steer_id"]
    assert ref(reply) == ref(steer)
    return reply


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
    refused(mcp.call("followup", **args), "task_not_ready")
    binary.unlink()
    lab.peers.release("codex", "before-steer")
    pending = mcp.begin_call("steer", **args)
    lab.peers.wait_gate("codex", "steer-on-wire")
    [outbound] = lab.peers.received("codex", method="turn/steer")
    [recorded] = db_read(lab, """
        SELECT o.operation_id,b.turn_id,json_extract(b.native_turn,'$'),
               json_extract(a.intent,'$.arguments.client_user_message_id')
        FROM action a JOIN operation o ON a.op=o.id JOIN turn b ON b.op=o.id
        WHERE a.kind='steer' AND a.scope_key=?
    """, ("steer:" + json.dumps(args["request_key"]),))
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
    assert any(entry.get("turnId") == TURN_ID and entry.get("item", {}).get("id") == late["id"]
               and entry["item"].get("text") == LATE
               for row in lab.peers.events("codex") for entry in row.get("message", {}).get("result", {}).get("data", ()))
    public_state(mcp, launch, sent, "in_turn")
    actions = details(mcp, launch["task_id"], "actions", turn_id=done["turn_id"], limit=71)
    assert any(row["kind"] == "steer" and row["action_id"] == sent["steer_id"] and row["phase"] == "confirmed"
               for row in actions)
    assert mcp.close() == 0
    binary.symlink_to(peer)
    mcp = connect(lab, "--codex-binary", binary, "--codex-home", lab.env["CODEX_HOME"])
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


@pytest.mark.parametrize(("reply_state", "late_reply", "layout"), [
    ("accepted", False, "split"),
    ("accepted", True, "split"),
    ("send_unknown", False, "split"),
    ("send_unknown", True, "split"),
    ("rejected", False, "split"),
    ("rejected", True, "split"),
    ("rejected", False, "one-after"),
    ("rejected", True, "one-after"),
    ("rejected", False, "one-before"),
    ("rejected", True, "one-before"),
    ("rejected", False, "both-before"),
    ("rejected", True, "both-before"),
])
def test_steer_reply_and_original_history_order(lab, reply_state, late_reply, layout):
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
    original = codex_head(mcp, launch, lambda body: body.get("native_start_evidence"))
    lab.peers.release("codex", "active")
    args = arguments(launch)
    first = mcp.call("steer", **args)
    assert first.get("state") == ("send_unknown" if late_reply else reply_state), first
    assert first["turn_id"] == original["turn_id"] and not first["replayed"]
    lab.peers.release("codex", "before-history")
    scope = {"task_id": launch["task_id"], "turn_id": original["turn_id"]}

    if late_reply:
        lab.peers.wait_gate("codex", "late-reply")
        lab.peers.release("codex", "late-reply")
    terminal = eventually(lambda: mcp.call("wait", task_id=scope["task_id"], seconds=0.1),
                          lambda row: row["prompt_terminal"] and not row["in_flight"])
    replay = public_state(mcp, launch, first, "in_turn")
    if reply_state == "rejected":
        replay = eventually(lambda: mcp.call("steer", **args), lambda row: row.get("evidence_conflict") is True)
    assert replay.get("evidence_conflict", False) is (reply_state == "rejected")
    [(receipt,)] = db_read(lab, "SELECT receipt FROM action WHERE action_id=?", (replay["steer_id"],))
    proof = json.loads(receipt)["attempts"][-1]
    assert proof["basis"] == "steer_in_turn"
    assert proof["native_id"] == inserted["id"] and len(proof["source_sha256"]) == 64
    page, answer = pages(mcp, "result", limit=7, **scope)
    assert ref(terminal) == ref(page) == ref(original)
    assert terminal["terminal_kind"] == terminal["state"] == "completed"
    assert terminal["final"] == page["final"] and terminal["answer_characters"] == len(answer)
    if layout == "one-after" or layout == "split" and reply_state != "rejected":
        assert answer == LATE and page["final"]
    elif answer:
        originals = [item["text"] for item in items if item["type"] == "agentMessage"]
        assert answer in originals + ["\n\n".join(originals)]
    reads = lab.peers.received("codex", method="thread/items/list")
    assert all(row["params"]["turnId"] == TURN_ID for row in reads)
    assert any(row["params"].get("cursor") for row in reads)
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    assert len(lab.peers.received("codex", method="turn/start")) == 1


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
    assert db_read(lab, "SELECT action_id FROM action WHERE kind='steer' AND scope_key=?",
                   ("steer:" + json.dumps(args["request_key"]),)) == []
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
    assert result["write_status"] == ("not_written" if trace else "written")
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
    allowed = {"rejected"} if conflict else {"send_unknown", "in_turn"}
    assert first["state"] in allowed
    assert first["write_status"] in ("unknown", "written") and ref(first) == ref(original)
    if after_error:
        lab.peers.release("codex", "after-error")
    done = codex_answer(mcp, launch, LATE)
    if conflict:
        lab.peers.release("codex", "terminal-before-item")
    expected = "in_turn" if item else "send_unknown"
    replay = public_state(mcp, launch, first, expected)
    [action] = [row for row in details(mcp, launch["task_id"], "actions", turn_id=original["turn_id"])
                if row["action_id"] == replay["steer_id"]]
    assert replay["turn_id"] == original["turn_id"] == done["turn_id"]
    assert action["phase"] == ("confirmed" if item else "sent")
    assert action.get("evidence_conflict", False) is replay.get("evidence_conflict", False) is conflict
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    assert len(lab.peers.received("codex", method="turn/start")) == 1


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
    assert mcp.close() == 0
    leave_original_process_unverified(lab, active)
    mcp = connect(lab, codex=True)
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


@pytest.mark.parametrize(("explicit", "measure_writer"), [(True, False), (False, False), (False, True)],
                         ids=("explicit", "unknown", "concurrent-writer"))
def test_original_steering_evidence_replays_after_restart_without_resending(lab, explicit, measure_writer):
    from chancery.common import fingerprint
    from chancery.tasks.codex import _inbound_evidence

    mcp = connect(lab, codex=True)
    error = "no active turn to steer" if explicit else "Internal error"
    outgoing, response = steer_steps(INSTRUCTION, rejection=error)
    response["send"]["error"]["code"] = -32600 if explicit else -32603
    added = user_message_step(captured_parameter("steer-client-id"), text=INSTRUCTION)
    lab.peers.plan("codex", [
        *opening(lab), *turn_steps(), {"gate": "active"}, outgoing, response, {"gate": "after-error"}, added,
        *final_turn(lab, text=LATE, history=[[added["send"]["params"]["item"]], [final_item(LATE)]]),
    ])
    launch, _ = begin_codex(mcp, lab)
    lab.peers.wait_gate("codex", "active")
    original = active_turn(mcp, launch)
    lab.peers.release("codex", "active")
    args = arguments(launch)
    first = mcp.call("steer", **args)
    assert first["state"] == ("rejected" if explicit else "send_unknown")
    lab.peers.release("codex", "after-error")
    assert ref(codex_answer(mcp, launch, LATE)) == ref(original)
    verified = public_state(mcp, launch, first, "in_turn")
    assert verified.get("evidence_conflict", False) is explicit
    assert mcp.close() == 0

    env = None
    if measure_writer:
        checking, proceed = (lab.directory / name for name in ("checking-steer", "finish-steer"))
        env = child_probe(lab, f"""
            from pathlib import Path
            from time import monotonic, sleep
            from chancery.tasks.modeb import ModeBTaskService

            lookup = ModeBTaskService.steer_receipt

            def check(self, db, *args, **kwargs):
                saved = lookup(self, db, *args, **kwargs)
                if saved is not None:
                    Path({str(checking)!r}).touch()
                    deadline = monotonic() + 8
                    while not Path({str(proceed)!r}).exists():
                        assert monotonic() < deadline
                        sleep(.005)
                return saved

            ModeBTaskService.steer_receipt = check
        """)
    recovered = connect(lab, codex=True, env=env)
    rpc = recovered.begin_call("steer", **args)
    if measure_writer:
        try:
            eventually(checking.exists, bool)
            with closing(sqlite3.connect(lab.root / "store/state.sqlite3", timeout=0)) as sibling:
                sibling.execute("BEGIN IMMEDIATE")
                sibling.rollback()
        finally:
            proceed.touch()
    repeat = recovered.receive_call(rpc)
    assert repeat == verified
    [action] = [row for row in details(recovered, original["task_id"], "actions", turn_id=original["turn_id"])
                if row["action_id"] == verified["steer_id"]]
    assert action["state"] == "in_turn" and action.get("evidence_conflict", False) is explicit
    assert action["message"] == repeat["message"]
    assert ("conflicting evidence" if explicit else "matching user message") in repeat["message"]
    [(receipt,)] = db_read(lab, "SELECT receipt FROM action WHERE action_id=?", (action["action_id"],))
    proof = json.loads(receipt)["attempts"][-1]
    inbound = [entry["message"] for entry in lab.peers.events("codex", connection=1) if entry["event"] == "send"]
    item = next(message for message in inbound if message.get("method") == added["send"]["method"]
                and message["params"]["item"]["id"] == proof["native_id"])
    assert proof["source_sha256"] == fingerprint(_inbound_evidence(item["method"], item))
    if explicit:
        reply = next(message for message in inbound if message.get("error") == response["send"]["error"])
        assert proof["steer_reply"] == {"basis": "steer_rejected",
                                        "source_sha256": fingerprint(_inbound_evidence("turn/steer", reply))}
    assert recovered.close() == 0
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    assert lab.peers.events("codex", connection=2) == []
