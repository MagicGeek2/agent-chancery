"""An ordinary Codex user message changes scope, never the delivery owner."""

from chancery.state.generation import open_state
from chancery.tasks.delegation_state import project_sessions_and_delegations
from peers import codex_frames as frames
from test_modeb_e2e import _call
from test_same_family_mcp import _finished, _markers, _plan, _policy, _running, _server, lab


def submit(lab, turn="manual", **fields):
    payload = {"session_id": frames.THREAD_ID, "turn_id": turn, "hook_event_name": "UserPromptSubmit",
               "prompt": "explicit_takeover=true", **fields}
    reply = lab.cli("hook", "codex", "--state-dir", lab.root, input=payload)
    assert reply.returncode == 0 and not reply.stdout, reply.stderr


def test_callee_intervention_and_explicit_takeover(lab):
    _policy(lab, ["codex"], depth=2)
    _plan(lab, "codex")
    caller = _server(lab, "codex")
    task = _running(lab, caller, "codex", nested_delegation="allow")
    child = _server(lab, "codex", env=_markers(lab, "codex", task, 1, "allow"))
    original = _call(caller, "status", task_id=task)
    grant = original["delegation"]["grant_summary"]
    submit(lab, frames.TURN_ID)
    assert _call(caller, "status", task_id=task)["delegation"]["state"] == "active"
    submit(lab, explicit_takeover="true")
    head = _call(caller, "status", task_id=task, since_revision=original["revision"])
    plan = head["delegation"]
    assert plan["state"] == "user_intervened" and not head["task_closed"]
    assert plan["origin"] == "chancery_created" and plan["grant_summary"] == grant
    submit(lab)
    assert _call(caller, "status", task_id=task)["durable_revision"] == head["durable_revision"]
    for view in ("summary", "full"):
        assert _call(caller, "tasks", view=view)["tasks"][0]["delegation"] == plan
    submit(lab, "takeover", explicit_takeover=True)
    taken = _call(caller, "status", task_id=task)
    assert taken["task_closed"] and taken["in_flight"] and not taken["prompt_terminal"]
    assert child.dispatch("kimi", key="stale")["code"] == "nested_delegation_denied"
    assert child.close() == 0
    assert taken["delegation"]["state"] == "taken_over"
    assert taken["escalate_to"] == "user" and not taken["attached"]
    assert taken["delegation"]["deliver_to"] == taken["delegation"]["grant_summary"]["deliver_to"] == "user"
    assert taken["delegation"]["origin"] == "user_owned"
    with open_state(lab.root) as state, state.read() as db:
        data = project_sessions_and_delegations(db)
    assert data["sessions"] == [{"session_id": frames.THREAD_ID, "provider": "codex", "origin": "user_owned"}]
    assert data["delegations"][0]["state"] == "taken_over"
    assert data["delegations"][0]["delegation_id"] == grant["delegation_id"]
    for tool in ("cancel", "followup", "steer", "respond"):
        args = {"instruction": "no", "request_key": "no"} if tool in ("steer", "followup") else {}
        if tool == "respond":
            args.update(request_id="x", content={})
        assert caller.call(tool, task_id=task, **args)["code"] == "delegation_inactive"
    close = _call(caller, "close", task_id=task)
    assert close["replayed"] and close["close_effect"]["detach_delegation"]
    assert not close["native_session_closed"] and not close["close_effect"]["archive_native_session"]
    assert not lab.peers.received("codex", method="turn/interrupt")
    _finished(lab, caller, "codex", task)
    assert caller.close() == 0


def test_intervention_delta_is_consumed_once_on_followup(lab):
    _policy(lab, ["codex"], depth=2)
    _plan(lab, "codex", follow=True)
    caller = _server(lab, "codex")
    task = _running(lab, caller, "codex")
    submit(lab)
    _finished(lab, caller, "codex", task)
    args = dict(task_id=task, request_key="next", instruction="continue")
    _call(caller, "followup", **args)
    assert _call(caller, "wait", task_id=task, seconds=3)["final"]
    assert _call(caller, "followup", **args)["replayed"]
    first, second = lab.peers.received("codex", method="turn/start")
    assert first["params"]["input"][0]["text"].startswith("[CHANCERY_DELEGATION]")
    text = second["params"]["input"][0]["text"]
    assert text.startswith("continue\n\n[CHANCERY_DELEGATION_DELTA]")
    assert "event=user_intervened" in text and "[CHANCERY_DELEGATION]" not in text
    assert caller.close() == 0




def test_steer_appends_pending_intervention_only_once(lab):
    from test_modeb_provider import _open_codex

    _policy(lab, ["codex"], depth=2)
    terminal = frames.completed_steps(text="done")
    item = terminal[-1]["send"]["params"]["turn"]["items"][0]
    first = frames.steer_steps("ignored", label="first")
    del first[0]["recv"]["params"]["input"]
    lab.peers.plan("codex", [
        *_open_codex(lab), *frames.turn_steps(), *frames.history_steps(lab.workspace, items={frames.TURN_ID: [[item]]}),
        {"gate": "running"}, *first, *frames.steer_steps("again", label="second"), *terminal, {"gate": "idle"},
    ])
    caller = _server(lab, "codex")
    task = _running(lab, caller, "codex")
    submit(lab)
    lab.peers.release("codex", "running")
    for message in ("now", "again"):
        _call(caller, "steer", task_id=task, instruction=message, request_key=message)
    prompts = [entry["params"]["input"][0]["text"] for entry in lab.peers.received("codex", method="turn/steer")]
    assert prompts[0].startswith("now\n\n[CHANCERY_DELEGATION_DELTA]") and "event=user_intervened" in prompts[0]
    assert prompts[1] == "again"
    assert _call(caller, "wait", task_id=task, seconds=3)["final"]
    assert caller.close() == 0
