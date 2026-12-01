"""Exercise the v0.2.5 peer additions without product code."""

import pytest

from tests.contract import test_v024_codex_peer as wire
from tests.peers.codex_frames import (
    THREAD_ID, TURN_ID, agent_message_steps, captured_parameter, command_steps, frame,
    history_steps, initialize_steps, resume_steps, settings_updated, steer_steps,
    thread_steps, turn_steps, user_item, user_message_step,
)


def test_peer_permission_frames(lab):
    selected = {"type": "readOnly"}
    mismatched = {"type": "workspaceWrite"}
    lab.peers.plan("codex", [
        *initialize_steps(),
        *thread_steps(lab.workspace, params={"sandbox": "read-only"}, params_absent=("approvalPolicy",),
                      settings={"sandbox": selected}, omit_settings=("approvalPolicy",)),
        *turn_steps(params={"sandboxPolicy": selected}, params_absent=("approvalPolicy",),
                    before_started="before-start"),
        *command_steps(lab.workspace, command=f"{lab.directory / 'bin' / 'probe'} --offline-sentinel"),
        {"send": frame("usage-first")},
        settings_updated(lab.workspace, sandboxPolicy=mismatched, approvalPolicy="never"),
        *resume_steps(lab.workspace, settings={"sandbox": mismatched, "approvalPolicy": "never"},
                      params_absent=("sandbox", "approvalPolicy")),
    ])
    client = wire.start(lab)
    wire.initialize(client)
    wire.request(client, "thread/start", {
        "cwd": str(lab.workspace), "historyMode": "paginated", "sandbox": "read-only",
    }, "thread")
    result = wire.reply(client, "thread")["result"]
    assert result["sandbox"] == selected and "approvalPolicy" not in result
    assert wire.read(client)["method"] == "thread/started"
    wire.request(client, "turn/start", {"threadId": THREAD_ID, "sandboxPolicy": selected}, 1)
    lab.peers.wait_gate("codex", "before-start")
    assert not wire.sent(lab, "turn/started")
    lab.peers.release("codex", "before-start")
    wire.start_turn_events(client)
    started, done = (wire.read(client) for _ in range(2))
    assert (started["method"], done["method"]) == ("item/started", "item/completed")
    assert started["params"]["item"]["id"] == done["params"]["item"]["id"]
    assert wire.read(client)["params"]["turnId"] == TURN_ID
    update = wire.read(client)
    assert update["method"] == "thread/settings/updated"
    assert set(update["params"]) == {"threadId", "threadSettings"}
    assert update["params"]["threadSettings"]["sandboxPolicy"] == mismatched
    wire.request(client, "thread/resume", {
        "threadId": THREAD_ID, "cwd": str(lab.workspace), "excludeTurns": True,
    }, "resume")
    resume = wire.reply(client, "resume")["result"]
    assert (resume["sandbox"], resume["approvalPolicy"]) == (mismatched, "never")


@pytest.mark.parametrize("outcome", ("accepted", "rejected", "lost-reply"))
def test_peer_steer_and_paginated_client_id(lab, outcome):
    instruction = "Use the new calibration marker."
    client_id = "client-id-assigned-after-plan"
    steer = steer_steps(
        instruction, before_reply="steer-written",
        rejection="no active turn to steer" if outcome == "rejected" else None,
        disconnect=outcome == "lost-reply",
    )
    early = agent_message_steps(text="Early answer", item_id="early")[-1]
    late = agent_message_steps(text="Answer after insertion", item_id="late")[-1]
    addition = user_message_step(captured_parameter("steer-client-id"), text=instruction, item_id="addition")

    def history(item):
        return history_steps(lab.workspace, items={TURN_ID: [
            [early["send"]["params"]["item"]], [item, late["send"]["params"]["item"]],
        ]})

    steps = [*initialize_steps(), *thread_steps(lab.workspace), *turn_steps(), early, *steer]
    if outcome == "accepted":
        steps += [addition, late, {"send": frame("turn-completed")}, *history(addition["send"]["params"]["item"])]
    lab.peers.plan("codex", steps)
    client = wire.start(lab)
    wire.initialize(client)
    wire.create_thread(client, lab.workspace)
    wire.begin_turn(client)
    wire.start_turn_events(client)
    assert wire.read(client)["params"]["item"]["id"] == "early"
    wire.request(client, "turn/steer", {
        "threadId": THREAD_ID, "expectedTurnId": TURN_ID, "clientUserMessageId": client_id,
        "input": [{"type": "text", "text": instruction, "text_elements": []}],
    }, "steer")
    lab.peers.wait_gate("codex", "steer-written")
    [request] = lab.peers.received("codex", method="turn/steer")
    assert request["params"]["clientUserMessageId"] == client_id
    assert not [row for row in lab.peers.events("codex")
                if row["event"] == "send" and row["message"].get("id") == "steer"]
    lab.peers.release("codex", "steer-written")
    if outcome == "rejected":
        assert wire.reply(client, "steer")["error"] == {"code": -32600, "message": "no active turn to steer"}
        # The peer records the scripted fault after flushing the reply.
        client.finish()
        return
    if outcome == "lost-reply":
        client.finish(17)
        item = user_item(client_id, text=instruction, item_id="addition")
        lab.peers.plan("codex", [*initialize_steps(), *history(item)], connection=2)
        client = wire.start(lab)
        wire.initialize(client)
    else:
        assert wire.reply(client, "steer")["result"] == {"turnId": TURN_ID}
        assert wire.read(client)["params"]["item"]["clientId"] == client_id
        assert wire.read(client)["params"]["item"]["id"] == "late"
        assert wire.read(client)["method"] == "turn/completed"
    first = wire.read_items(client, TURN_ID)
    second = wire.read_items(client, TURN_ID, cursor=first["nextCursor"])
    assert [row["item"]["id"] for row in first["data"]] == ["early"]
    assert second["data"][0]["item"]["clientId"] == client_id
    assert second["data"][1]["item"]["id"] == "late" and second["nextCursor"] is None
