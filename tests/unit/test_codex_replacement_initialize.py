"""Exercise a failed recovery handshake and the next public followup."""

import pytest

from contract.mcp_cases import accepted
from peers.codex_frames import initialize_steps, resume_steps, turn_steps
from unit.codex_service_cases import (
    SECOND_TURN, answer_text, child_probe, delivered_answer, finish_turn, head_when, opening, selected_turn, serve_codex,
)


def rejected_attempt(client, task, key, code):
    args = {"task_id": task, "request_key": key, "instruction": "A new explicit question"}
    receipt = accepted(client.call("followup", **args), "codex")
    head = head_when(client, receipt, lambda row: row.get("write_status") == "not_written" and row.get("diagnostic"))
    assert head["diagnostic"]["code"] == code
    assert head["acceptance"] == "prompt_not_sent" and not head["native_prompt_send_unknown"]
    replay = client.call("followup", **args)
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    return args, receipt


@pytest.mark.parametrize(("fault", "code", "restart"), [
    pytest.param("malformed", "native_protocol_unsupported", False, id="malformed"),
    pytest.param("exit", "native_connection_lost", False, id="process-exit"),
    pytest.param("eof", "native_connection_lost", False, id="stdout-eof"),
    pytest.param("timeout", "native_rpc_timeout", False, id="timeout"),
    pytest.param("malformed", "native_protocol_unsupported", True, id="restart-after-malformed"),
])
def test_codex_followup_uses_new_connection_after_failed_initialize(lab, fault, code, restart):
    original_text = "Answer delivered before the recovery attempts"
    latest_text = "Answer delivered on the fresh connection"
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *finish_turn(lab, original_text)], connection=1)
    lab.peers.plan("codex", [*initialize_steps(), *resume_steps(lab.workspace, conflict=True)], connection=2)
    request, _, _ = initialize_steps()
    failure = {
        "malformed": [{"send": {"result": {"userAgent": ""}}, "reply_to": "initialize"}],
        "exit": [{"exit": 17}],
        "eof": [{"close_stdout": True}],
        "timeout": [],
    }
    lab.peers.plan("codex", [request, *failure[fault]], connection=3)
    lab.peers.plan("codex", [
        *initialize_steps(), *resume_steps(lab.workspace), *turn_steps(turn_id=SECOND_TURN),
        *finish_turn(lab, latest_text, turn_id=SECOND_TURN),
    ], connection=4)

    owner = serve_codex(lab)
    original = delivered_answer(owner, accepted(owner.dispatch("codex"), "codex"), original_text)
    original_turn = selected_turn(owner, original)
    assert owner.close() == 0

    env = {}
    withhold_reply = lab.directory / "withhold-initialize-reply"
    if fault == "timeout":
        env = child_probe(lab, f"""
            from pathlib import Path
            from chancery.tasks.codex import CodexDriver

            call = CodexDriver._call
            withhold_reply = Path({str(withhold_reply)!r})

            def shorten_initialize(self, method, *args, **kwargs):
                if method != "initialize" or not withhold_reply.exists():
                    return call(self, method, *args, **kwargs)
                previous, self._rpc_timeout = self._rpc_timeout, 1.0
                try:
                    return call(self, method, *args, **kwargs)
                finally:
                    self._rpc_timeout = previous

            CodexDriver._call = shorten_initialize
        """)
    client = serve_codex(lab, env=env)
    task = original["task_id"]
    rejected_attempt(client, task, "native-writer-conflict", "native_owner_conflict")
    if fault == "timeout":
        withhold_reply.touch()
    failed_args, failed = rejected_attempt(client, task, "replacement-initialize-failed", code)
    if fault == "timeout":
        withhold_reply.unlink()
    assert [frame["method"] for frame in lab.peers.received("codex", connection=3)] == ["initialize"]

    if restart:
        assert client.close() == 0
        client = serve_codex(lab)
        replay = client.call("followup", **failed_args)
        assert replay["replayed"] and replay["operation_id"] == failed["operation_id"]
        assert lab.peers.events("codex", connection=4) == []

    latest = accepted(client.call("followup", task_id=task, request_key="fresh-explicit-attempt",
                                  instruction="Use a fresh recovery connection"), "codex")
    advanced = head_when(client, latest, lambda row: row.get("final") or (
        row.get("write_status") == "not_written" and row.get("diagnostic")
    ))
    assert advanced["final"], advanced
    delivered = delivered_answer(client, latest, latest_text, native_turn=SECOND_TURN)
    assert delivered["turn_id"] != original["turn_id"]
    assert answer_text(client, original) == original_text
    retained = selected_turn(client, original)
    assert all(retained[name] == original_turn[name] for name in ("native_turn_id", "terminal_kind", "answer_attribution", "connection_id"))
    assert client.close() == 0

    assert len(lab.peers.received("codex", connection=2, method="thread/resume")) == 1
    assert lab.peers.received("codex", connection=2, method="turn/start") == []
    assert lab.peers.received("codex", connection=3, method="turn/start") == []
    [resume] = lab.peers.received("codex", connection=4, method="thread/resume")
    [start] = lab.peers.received("codex", connection=4, method="turn/start")
    assert resume["params"]["threadId"] == start["params"]["threadId"]
