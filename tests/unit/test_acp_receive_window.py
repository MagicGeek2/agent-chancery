"""Check that partial ACP frames are assigned at their first read."""

import base64
import gzip
import json
from textwrap import dedent

import pytest

from contract.mcp_cases import (
    accepted, chunk, details, eventually, native_result, native_session, pages, plan_acp_resume, prompt, ref, retired,
    settled,
)
from fixtures.hosts.interaction_wire import (
    assert_interaction_hint, bash_input, callback, no_send, permission, prefix, reply, selected, terminal_steps,
    text_block, waiting,
)
from peers.control import startup_steps
from tests.contract.v024_cases import connect
from unit.test_a_regressions import _retained, _tip


@pytest.mark.parametrize("variant", ["form", "options-conflict", "permission-new-generation"])
def test_kimi_wait_pins_requests_while_the_next_native_frame_is_partial(lab, variant):
    startup, session = prefix(lab, "kimi")
    if variant == "form":
        request = callback(0, "elicitation/create", session, toolCallId="form", mode="form",
                           message="请选择颜色", requestedSchema={"type": "object", "properties": {}})
        initial = [request]
        following = request
        answer_args = {"content": {}}
        expected = reply(0, action="accept", content={})
        kind = "question"
    elif variant == "options-conflict":
        tool = {"toolCallId": "question", "title": "AskUserQuestion", "content": text_block("请选择颜色")}
        options = [{"optionId": "blue", "kind": "allow_once", "name": "蓝色"}]
        request = callback(0, "session/request_permission", session, toolCall=tool, options=options)
        initial = [request]
        following = callback(0, "session/request_permission", session,
                             toolCall={**tool, "content": text_block("请选择形状")}, options=options)
        answer_args = {"option_id": "blue"}
        expected = selected(0, "blue")
        kind = "question"
    else:
        common = "printf '" + "a" * 60
        initial = permission(session, {"command": common + "original'"})
        following = bash_input(session, {"command": common + "changed'"})
        expected = selected(0, "reject")
        kind = "permission"

    wire = json.dumps(following["send"], ensure_ascii=False) + "\n"
    prefix_at = wire.index('"params"') + len('"params"')
    lab.peers.plan("kimi", [
        *startup, *initial, {"gate": "split-request"}, {"raw": wire[:prefix_at]},
        {"gate": "finish-frame"}, {"raw": wire[prefix_at:]},
        *([] if variant == "options-conflict" else [expected]),
        {"gate": "finish"}, *terminal_steps(session, "original turn ends"),
    ])
    mcp = connect(lab)
    receipt = accepted(mcp.dispatch("kimi"), "kimi")
    task = receipt["task_id"]
    before, request = waiting(mcp, task, kind)
    assert_interaction_hint(before)
    original_ref = ref(before)
    if kind == "permission":
        original_review = request["permission_review"]
        assert original_review["status"] == "ready"

    lab.peers.wait_gate("kimi", "split-request")
    lab.peers.release("kimi", "split-request")
    lab.peers.wait_gate("kimi", "finish-frame")
    partial = eventually(
        lambda: mcp.call("status", task_id=task),
        lambda head: head.get("pending_requests_limitation") == "native_projection_pending"
        and head["projection"]["pending_record_count"] == 0,
    )
    assert ref(partial) == original_ref and partial["state"] == before["state"]
    assert [item["request_id"] for item in partial["pending_requests"]] == [request["request_id"]]
    assert "hint" not in partial

    single = mcp.call("wait", task_id=task, seconds=0)
    timed = mcp.call("wait", task_id=task, seconds=.05)
    changed = mcp.call("wait", task_id=task, since_revision=before["revision"], seconds=0)
    unchanged = mcp.call("wait", task_id=task, since_revision=partial["revision"], seconds=0)
    assert unchanged == {"unchanged": True, "revision": partial["revision"], "wait_timed_out": True}
    batch = mcp.call("wait", tasks=[original_ref], seconds=0)
    assert batch["wait_timed_out"] and not batch["needs_interaction"]
    [in_flight] = batch["in_flight"]
    for head in (single, timed, changed, in_flight):
        assert ref(head) == original_ref
        assert head["state"] == partial["state"] and head["pending_requests"] == partial["pending_requests"]
        assert head["pending_requests_limitation"] == "native_projection_pending"
        assert "respond" not in head["hint"]
        assert head["read"] == {"tool": "wait", "arguments": {"tasks": [original_ref], "seconds": 0}}
    assert single["wait_timed_out"] and timed["wait_timed_out"]
    assert not [row for row in lab.peers.received("kimi") if "result" in row]

    if variant == "form":
        other_startup, other_session = prefix(lab, "dsh")
        lab.peers.plan("dsh", [*other_startup, *terminal_steps(other_session, "unrelated turn ends")])
        other = accepted(mcp.dispatch("dsh", key="other-task"), "dsh")
        completed_ref = ref(settled(mcp, other["task_id"]))
        mixed = mcp.call("wait", tasks=[original_ref, completed_ref], seconds=0)
        assert not mixed["needs_interaction"] and [ref(item) for item in mixed["in_flight"]] == [original_ref]
        assert [ref(item) for item in mixed["completed"]] == [completed_ref] and not mixed["wait_timed_out"]

    lab.peers.release("kimi", "finish-frame")
    reply_ref = {"task_id": task, "request_id": request["request_id"]}
    if variant == "options-conflict":
        conflict = eventually(lambda: mcp.call("status", task_id=task),
                              lambda head: head.get("diagnostic", {}).get("origin") == "native_callback_conflict")
        assert not conflict["pending_requests"]
        mixed = mcp.call("wait", tasks=[original_ref], seconds=0)
        assert not mixed["needs_interaction"] and mixed["in_flight"][0]["diagnostic"] == conflict["diagnostic"]
        no_send(mcp.call("respond", **reply_ref, **answer_args), "binding_mismatch")
    else:
        current = eventually(lambda: mcp.call("status", task_id=task),
                             lambda head: bool(head.get("pending_requests")) and "pending_requests_limitation" not in head
                             and (kind == "question" or head["pending_requests"][0]["permission_review"].get(
                                 "latest_native_frontier") is not None))
        [pending] = current["pending_requests"]
        assert pending["request_id"] == request["request_id"]
        [ready] = mcp.call("wait", tasks=[original_ref], seconds=0)["needs_interaction"]
        assert ref(ready) == original_ref
        assert_interaction_hint(ready)
        if kind == "permission":
            assert pending["generation"] > request["generation"]
            no_send(mcp.call("respond", **original_review["respond_args"], option_id="approve_once"), "permission_changed")
            approved = {**pending["permission_review"]["respond_args"], "option_id": "reject"}
        else:
            assert pending["generation"] == request["generation"]
            approved = {**reply_ref, **answer_args}
        first = mcp.call("respond", **approved)
        assert first["delivery"]["write_status"] == "written"
        lab.peers.wait_gate("kimi", "finish")
        assert mcp.call("respond", **approved)["replayed"] is True
        sent = mcp.call("wait", tasks=[original_ref], seconds=0)
        assert not sent["needs_interaction"] and not sent["in_flight"][0].get("hint")

    lab.peers.release("kimi", "finish")
    assert ref(settled(mcp, task)) == original_ref
    writes = [row for row in details(mcp, task, "actions")["actions"]
              if row["kind"] == "reply" and row["write_status"] == "written"]
    messages = [row for row in lab.peers.received("kimi") if "result" in row]
    if variant == "options-conflict":
        assert writes == messages == []
    else:
        assert len(writes) == 1 and writes[0]["attempt_no"] == 1
        assert messages == [expected["recv"]]


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_acp_late_split_frame_and_same_message_tail_stay_out_of_next_turn(lab, provider):
    session = native_session(provider)
    marker = "old-tail-first-fragment"
    read_witness = lab.directory / "prefix-read"
    hooks = lab.directory / "receive-hook"
    hooks.mkdir()
    (hooks / "sitecustomize.py").write_text(dedent(f"""
        from pathlib import Path
        from threading import Event
        from chancery.tasks.controller import Controller

        original_read = Controller._read_native_stdout
        original_retire = Controller._ready_to_retire
        first_prefix = Event()

        def witnessed_read(self, fd, size):
            block, window = original_read(self, fd, size)
            if {marker.encode()!r} in block and not block.endswith(b"\\n"):
                Path({str(read_witness)!r}).touch()
                first_prefix.set()
            return block, window

        def retire_after_prefix(self):
            ready = original_retire(self)
            if ready and self.epoch == 1:
                assert first_prefix.wait(timeout=5), "old native frame prefix was never read"
            return ready

        Controller._read_native_stdout = witnessed_read
        Controller._ready_to_retire = retire_after_prefix
    """), encoding="utf-8")

    def tagged(text, message_id):
        step = chunk(provider, session, text)
        step["send"]["params"]["update"]["messageId"] = message_id
        return step

    old_id = "old-message"
    crossing = tagged(marker, old_id)["send"]
    wire = json.dumps(crossing) + "\n"
    related = tagged("old-tail-next-fragment", old_id)
    lab.peers.plan(provider, [
        *startup_steps(provider, lab.workspace, session_id=session),
        prompt(session, "original"), tagged("original answer", old_id),
        native_result("original", stopReason="end_turn"), {"raw": wire[:-5]},
    ])
    plan_acp_resume(lab, provider, session, [
        prompt(session, "followup", "next prompt"),
        {"raw": wire[-5:]}, related, {"gate": "before-current-activity", "fault": "cross-window-old-tail"},
        tagged("current answer", "current-message"), {"gate": "before-current-terminal"},
        native_result("followup", stopReason="end_turn"),
    ])
    mcp = lab.serve(env={"PYTHONPATH": str(hooks)})
    first = accepted(mcp.dispatch(provider), provider)
    task_id = first["task_id"]
    original = settled(mcp, task_id)
    old_resource = retired(lab, mcp, task_id)
    assert read_witness.is_file()
    later = accepted(mcp.call("followup", task_id=task_id, request_key="next", instruction="next prompt"), provider)
    lab.peers.wait_gate(provider, "before-current-activity", connection=2)
    [(replayed, _)] = _retained(lab, task_id, lambda frame: frame == related["send"])
    current = eventually(lambda: mcp.call("status", task_id=task_id),
                         lambda row: (row["projection"].get("consumed_seq") or 0) >= replayed["seq"])
    assert current["operation_id"] == later["operation_id"]
    assert not current["prompt_terminal"] and current["native_start_evidence"] is None
    assert pages(mcp, "result", task_id=task_id, turn_id=current["turn_id"])[1] == ""
    segment, through = _tip(lab, task_id)
    records = [json.loads(line) for line in gzip.decompress(segment.read_bytes()[:through]).splitlines()]
    incomplete = {base64.b64decode(row["raw"]): row for row in records
                  if row["direction"] == "in" and row["raw"] is not None and not row["well_formed"]}
    prefix, suffix = (incomplete[fragment.encode()] for fragment in (wire[:-5], wire[-5:]))
    assert prefix["connection_id"] == old_resource["attachment"]["connection_id"]
    assert suffix["connection_id"] == replayed["connection_id"] != prefix["connection_id"]
    assert prefix["receive_window"]["turn_id"] == original["turn_id"]
    assert suffix["receive_window"]["turn_id"] == current["turn_id"]
    assert all(row["turn_id"] is None and row["assignment_basis"] == "unparsed" for row in (prefix, suffix))

    lab.peers.release(provider, "before-current-activity", connection=2)
    lab.peers.wait_gate(provider, "before-current-terminal", connection=2)
    opened = eventually(lambda: mcp.call("status", task_id=task_id), lambda row: row["native_start_evidence"])
    [(recorded_open, _)] = _retained(lab, task_id, lambda frame: frame.get("params", {}).get(
        "update", {}).get("messageId") == "current-message")
    assert opened["native_start_evidence"]["native_record_ref"]["seq"] == recorded_open["seq"]
    lab.peers.release(provider, "before-current-terminal", connection=2)
    assert settled(mcp, task_id)["turn_id"] == current["turn_id"]
    assert pages(mcp, "result", task_id=task_id, turn_id=original["turn_id"])[1] == "original answer"
    assert pages(mcp, "result", task_id=task_id, turn_id=current["turn_id"])[1] == "current answer"
    assert mcp.close() == 0
