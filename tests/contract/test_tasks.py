import json
import shutil
import sqlite3
import time

import pytest

from mcp_cases import (
    accepted, chunk, db_read, details, digest, eventually, field_values, native_result, native_session,
    pages, peer_done, plan_acp_resume, prompt, recorded_turn, ref, refused, settled,
)
from peers.control import recording, startup_steps
from tests.unit.codex_service_cases import child_probe


def plan_turn(lab, provider, *, text="first answer", hold=None, connection=1):
    session = native_session(provider, str(connection))
    steps = startup_steps(provider, lab.workspace, session_id=session) + [prompt(session, "first")]
    if hold:
        steps.append({"gate": hold})
    steps.extend([chunk(provider, session, text), native_result("first", stopReason="end_turn")])
    lab.peers.plan(provider, steps, connection=connection)


def test_dispatch_workspace_advisory_is_bounded_and_best_effort(lab):
    env = child_probe(lab, """
        from pathlib import Path
        from chancery.tasks import reads

        original = reads.workspace_in_flight
        def advisory(db, workspace, operation_id):
            if Path(workspace).name == "broken-advisory":
                raise RuntimeError("synthetic advisory failure")
            return original(db, workspace, operation_id)
        reads.workspace_in_flight = advisory
    """)
    side = lab.workspace / "side"
    broken = lab.workspace / "broken-advisory"
    side.mkdir()
    broken.mkdir()
    (lab.workspace / "alias").symlink_to(".", target_is_directory=True)
    mcp = lab.serve(env=env)
    replies = []
    workspaces = [lab.workspace, side, lab.workspace, lab.workspace, lab.workspace, broken]
    for number, workspace in enumerate(workspaces, 1):
        session = native_session("kimi", str(number))
        lab.peers.plan("kimi", startup_steps("kimi", workspace, session_id=session) + [
            prompt(session, "first"), {"gate": "keep-running"},
        ], connection=number)
        request_workspace = "./alias" if number == 5 else str(workspace)
        replies.append(accepted(mcp.dispatch("kimi", workspace=request_workspace, key=f"neighbor-{number}",
                                             label=f"neighbor-{number}"), "kimi"))
        lab.peers.wait_gate("kimi", "keep-running", connection=number)
    for index in (0, 1, 5):
        assert "workspace_in_flight" not in replies[index]
    hints = replies[4]["workspace_in_flight"]
    assert [hint["operation_id"] for hint in hints] == [replies[i]["operation_id"] for i in (3, 2, 0)]
    assert [hint["label"] for hint in hints] == ['"neighbor-4"', '"neighbor-3"', '"neighbor-1"']
    assert all(set(hint) == {"task_id", "operation_id", "provider", "state", "label"} for hint in hints)
    assert hints[0]["task_id"] == replies[3]["task_id"] and hints[0]["provider"] == "kimi"
    expected = {row["operation_id"] for row in replies}
    eventually(lambda: mcp.call("tasks", state_filter="active", provider="kimi", scope="mine"),
               lambda page: {row["operation_id"] for row in page["tasks"]
                             if row["attention"]["category"] == "in_flight"} == expected)
    assert "workspace_in_flight" not in mcp.dispatch("kimi", workspace="./alias", key="neighbor-5", label="neighbor-5")


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_workspace_normpath_precedes_resolution_and_replay_needs_no_directory(lab, provider):
    a = lab.workspace / "a"
    b = lab.workspace / "b"
    a.mkdir()
    (b / "inner").mkdir(parents=True)
    (a / "s").symlink_to("../b/inner", target_is_directory=True)
    (a / "where.txt").write_text("workspace a", encoding="utf-8")
    (b / "where.txt").write_text("outside a", encoding="utf-8")
    session = native_session(provider)
    steps = startup_steps(provider, a, session_id=session)
    steps += [prompt(session, "one"), chunk(provider, session, "done"), native_result("one", stopReason="end_turn")]
    lab.peers.plan(provider, steps)
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch(provider, workspace="a/s/.."), provider)
    head = settled(mcp, receipt["task_id"])
    page = mcp.call("artifact", task_id=receipt["task_id"], relative_path="where.txt")
    assert page["text"] == "workspace a"
    assert lab.peers.received(provider, method="session/new")[0]["params"]["cwd"] == str(a.resolve())

    shutil.rmtree(a)
    replay = mcp.dispatch(provider, workspace="a")
    assert replay["replayed"] is True
    assert ref(replay) == ref(replay["operation"]) == ref(head)
    refused(mcp.dispatch(provider, workspace="a", instruction="other body"), "request_key_conflict")
    assert len(lab.peers.received(provider, method="session/prompt")) == 1


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_concurrent_idempotency_and_replay_returns_original_operation(lab, provider):
    session = native_session(provider)
    steps = startup_steps(provider, lab.workspace, session_id=session)
    steps += [
        prompt(session, "dispatch", "first prompt"), chunk(provider, session, "first answer"),
        native_result("dispatch", stopReason="end_turn"),
    ]
    lab.peers.plan(provider, steps)
    plan_acp_resume(lab, provider, session, [
        prompt(session, "followup", "next prompt"), {"gate": "followup-live"},
        chunk(provider, session, "next answer", message="message-2"), native_result("followup", stopReason="end_turn"),
    ])
    mcp = lab.serve()
    fields = dict(provider=provider, workspace=".", instruction="first prompt", request_key="stable")
    left = mcp.begin_call("dispatch", **fields)
    right = mcp.begin_call("dispatch", **fields, meta={"testCaller": "different"})
    replies = [mcp.receive_call(left), mcp.receive_call(right)]
    assert sorted(item["replayed"] for item in replies) == [False, True]
    first = settled(mcp, replies[0]["task_id"])
    assert {item["task_id"] for item in replies} == {first["task_id"]}
    assert {item["operation_id"] for item in replies} == {first["operation_id"]}

    followup = dict(task_id=first["task_id"], instruction="next prompt", request_key="stable")
    next_op = accepted(mcp.call("followup", **followup), provider)
    assert next_op["operation_id"] != first["operation_id"]
    lab.peers.wait_gate(provider, "followup-live", connection=2)
    historical = mcp.call("dispatch", **fields)
    assert historical["replayed"] and ref(historical) == ref(historical["operation"]) == ref(first)
    replay = mcp.call("followup", **followup)
    assert replay["replayed"] and replay["operation_id"] == next_op["operation_id"]
    refused(mcp.call("followup", **{**followup, "instruction": "a changed request"}), "request_key_conflict")
    refused(mcp.call("followup", **{**followup, "request_key": "a new request"}), "task_not_ready")
    assert len(lab.peers.received(provider, method="session/prompt")) == 1
    assert len(lab.peers.received(provider, connection=2, method="session/prompt")) == 1
    lab.peers.release(provider, "followup-live", connection=2)
    assert settled(mcp, first["task_id"])["operation_id"] == next_op["operation_id"]
    peer_done(lab, provider, connection=2)


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
@pytest.mark.parametrize("select_model", [False, True], ids=["native-default", "explicit-choice"])
def test_dispatch_negotiates_native_settings_and_context(lab, provider, select_model):
    session = native_session(provider)
    startup = startup_steps(provider, lab.workspace, session_id=session)
    options = startup[-1]["configure"]["options"]
    model = next(row for row in options if row["id"] == "model")
    alternatives = [value for value in field_values(model["options"], "value") if value != model["currentValue"]]
    chosen = alternatives[0] if select_model else model["currentValue"]
    args = {"model": chosen} if select_model else {}
    if provider == "dsh":
        args["constraints"] = "Keep the offline constraint visible."
        if select_model:
            args["reasoning_effort"] = "low"
    lab.peers.plan(provider, startup + [
        prompt(session, "one"), chunk(provider, session, "reply"), native_result("one", stopReason="end_turn"),
    ])
    mcp = lab.serve()
    reply = accepted(mcp.dispatch(provider, instruction="An offline task.", context="Read this context.", **args),
                     provider)
    settled(mcp, reply["task_id"])
    configuration = details(mcp, reply["task_id"], "configuration")
    observed_values = json.dumps(configuration, ensure_ascii=False)
    assert json.dumps(chosen, ensure_ascii=False)[1:-1] in observed_values
    assert json.dumps(alternatives[-1], ensure_ascii=False)[1:-1] in observed_values
    config_writes = lab.peers.received(provider, method="session/set_config_option")
    selected = {item["params"]["configId"]: item["params"]["value"] for item in config_writes}
    assert selected.get("model", model["currentValue"]) == chosen
    if provider == "dsh":
        assert selected.get("reasoning_effort", "high") == ("low" if select_model else "high")
    native_prompt = lab.peers.received(provider, method="session/prompt")[0]
    text_blocks = [block["text"] for block in native_prompt["params"]["prompt"] if block.get("type") == "text"]
    assert all(text in "\n".join(text_blocks) for text in ("An offline task.", "Read this context."))
    if provider == "dsh":
        assert args["constraints"] in "\n".join(text_blocks)


def test_tasks_cursor_retains_order_and_provider_filter(lab):
    mcp = lab.serve()
    order = []
    for provider, connection in [("kimi", 1), ("dsh", 1), ("kimi", 2)]:
        plan_turn(lab, provider, connection=connection)
        receipt = accepted(mcp.dispatch(provider, key=f"task-{connection}"), provider)
        order.append(settled(mcp, receipt["task_id"]))
    first = mcp.call("tasks", limit=1)
    assert ref(first["tasks"][0]) == ref(order[2])
    cursor = first["next_cursor"]
    refused(mcp.call("tasks", provider="kimi", cursor=cursor), "invalid_cursor")

    plan_turn(lab, "dsh", connection=2)
    late = accepted(mcp.dispatch("dsh", key="late"), "dsh")
    settled(mcp, late["task_id"])
    remainder = mcp.call("tasks", cursor=cursor)
    assert [ref(item) for item in remainder["tasks"]] == [ref(order[1]), ref(order[0])]
    assert remainder["next_cursor"] is None
    assert [ref(item) for item in mcp.call("tasks", provider="kimi")["tasks"]] == [ref(order[2]), ref(order[0])]


def test_wait_revision_timeout_and_mixed_wait_share_one_deadline(lab):
    mcp = lab.serve()
    refs = []
    for provider, connection in [("kimi", 1), ("dsh", 1), ("kimi", 2), ("dsh", 2)]:
        plan_turn(lab, provider, hold="live", connection=connection)
        receipt = accepted(mcp.dispatch(provider, key=f"active-{connection}"), provider)
        lab.peers.wait_gate(provider, "live", connection=connection)
        head = mcp.call("status", task_id=receipt["task_id"])
        refs.append(ref(head))
    task = refs[0]["task_id"]
    start = mcp.call("status", task_id=task)
    rev = start["revision"]
    assert mcp.call("status", task_id=task, since_revision=rev) == {"unchanged": True, "revision": rev}
    one = mcp.call("wait", task_id=task, seconds=0.1, since_revision=rev)
    assert one["unchanged"] and one["wait_timed_out"] and one["revision"] == rev

    before = time.monotonic()
    group = mcp.call("wait", tasks=refs + [refs[0]], seconds=0.5)
    elapsed = time.monotonic() - before
    assert group["wait_timed_out"] and not group["completed"] and not group["needs_interaction"]
    assert len(group["in_flight"]) == 4 and not group["unknown"]
    assert elapsed < 1.6, f"one deadline was exceeded: {elapsed:.3f}s"

    waiting = mcp.begin_call("wait", tasks=refs, seconds=3)
    lab.peers.release("kimi", "live")
    advanced = mcp.receive_call(waiting)
    assert not advanced["wait_timed_out"], advanced
    assert [ref(item) for item in advanced["completed"]] == [refs[0]]
    assert {item["task_id"] for item in advanced["in_flight"]} == {item["task_id"] for item in refs[1:]}
    assert mcp.call("status", task_id=task, since_revision=rev)["revision"] != rev


@pytest.mark.parametrize("provider", ["kimi", "dsh"])
def test_result_long_answer_old_turn_and_mixed_binding(lab, provider):
    session = native_session(provider)
    instruction, first_turn, body = recorded_turn(f"{provider}-long-output", lab.workspace, session)
    assert len(body) > 12000
    lab.peers.plan(provider, startup_steps(provider, lab.workspace, session_id=session) + first_turn)
    plan_acp_resume(lab, provider, session, [
        prompt(session, "new", "next instruction"), {"gate": "new-started"},
        chunk(provider, session, "临时🙂"), {"gate": "answer-grow"},
        chunk(provider, session, "变化"), native_result("new", stopReason="end_turn"),
    ])
    mcp = lab.serve()
    receipt = accepted(mcp.dispatch(provider, instruction=instruction), provider)
    task = receipt["task_id"]
    old = settled(mcp, task)
    first, text = pages(mcp, "result", task_id=task, limit=10000)
    assert text == body and first["total_characters"] == len(body)
    assert first["turn_id"] == old["turn_id"]
    empty = mcp.call("result", task_id=task, turn_id=old["turn_id"], offset=len(body))
    assert empty["text"] == "" and empty["eof"] is True
    refused(mcp.call("result", task_id=task, offset=len(body) + 1), "invalid_params")
    actions = mcp.call("result", task_id=task, section="actions", turn_id=old["turn_id"])
    assert ref(actions) == ref(old)
    refused(mcp.call("result", task_id=task, section="actions", turn_id="unbound-turn"), "binding_mismatch")
    plan = mcp.call("followup", task_id=task, instruction="next instruction", request_key="next")
    accepted(plan, provider)
    lab.peers.wait_gate(provider, "new-started", connection=2)
    current = mcp.call("status", task_id=task)
    assert current["operation_id"] == plan["operation_id"] and current["turn_id"] != old["turn_id"]
    wrong = {**ref(old), "turn_id": current["turn_id"]}
    mixed = mcp.call("wait", tasks=[ref(old), ref(current), wrong], seconds=0)
    assert [ref(item) for item in mixed["completed"]] == [ref(old)]
    assert [ref(item) for item in mixed["in_flight"]] == [ref(current)]
    assert mixed["unknown"][0]["reason"] == "binding_mismatch"
    refused(mcp.call("wait", tasks=[wrong], seconds=0), "binding_mismatch")
    _, old_text = pages(mcp, "result", task_id=task, turn_id=old["turn_id"], limit=10000)
    assert old_text == body
    turn = details(mcp, task, "turns", turn_id=old["turn_id"])
    assert old["operation_id"] in field_values(turn, "operation_id")
    original_rpc = lab.peers.received(provider, method="session/prompt")[0]["id"]
    assert any(type(item) is type(original_rpc) and item == original_rpc for item in field_values(turn, "prompt_rpc_id"))

    lab.peers.release(provider, "new-started", connection=2)
    lab.peers.wait_gate(provider, "answer-grow", connection=2)
    before = eventually(lambda: mcp.call("result", task_id=task, limit=2),
                        lambda page: page.get("total_characters") == 3)
    assert before["text"] == "临时" and before["next_offset"] == 2 and not before["eof"]
    lab.peers.release(provider, "answer-grow", connection=2)
    newest = settled(mcp, task)
    assert newest["operation_id"] == current["operation_id"]
    changed = mcp.call("result", task_id=task, turn_id=current["turn_id"], offset=2,
                       snapshot_sha256=before["snapshot_sha256"])
    if "code" in changed:
        refused(changed, "snapshot_changed")
    else:
        assert changed["snapshot_sha256"] != before["snapshot_sha256"]
    _, whole = pages(mcp, "result", task_id=task, turn_id=current["turn_id"], limit=2)
    assert whole == "临时🙂变化"
    old_expected = recording(f"{provider}-long-output")["checks"][0]["pages"][0]
    assert digest(body) == old_expected["snapshot_sha256"]


def test_info_calls_cursor_excludes_later_published_records(lab):
    plan_turn(lab, "kimi")
    mcp = lab.serve()
    task = accepted(mcp.dispatch(), "kimi")["task_id"]
    settled(mcp, task)
    # Successful short reads have no durable audit. Replays are mutating
    # invocations that publish independent proofs without resending prompts.
    for _ in range(3):
        assert mcp.dispatch()["replayed"]
    start_rows = eventually(
        lambda: db_read(lab, "SELECT invocation_id FROM call_audit "
                        "WHERE provider='kimi' AND tool='dispatch' AND published_seq IS NOT NULL"),
        lambda rows: len(rows) == 4,
    )
    first = mcp.call("info", provider="kimi", section="calls", limit=1)
    through = first["through_seq"]
    cursor = first["next_cursor"]
    assert len(first["records"]) == 1 and cursor
    refused(mcp.call("info", provider="dsh", section="calls", cursor=cursor), "invalid_cursor")
    for _ in range(2):
        assert mcp.dispatch()["replayed"]
    later = eventually(lambda: mcp.call("info", provider="kimi", section="calls", limit=1),
                       lambda page: page["through_seq"] > through)
    seen = {first["records"][0]["invocation_id"]}
    newer = later["records"][0]["invocation_id"]
    while cursor:
        page = mcp.call("info", provider="kimi", section="calls", limit=1, cursor=cursor)
        assert page["through_seq"] == through
        assert page["next_cursor"] != cursor
        for row in page["records"]:
            assert row["invocation_id"] not in seen and row["invocation_id"] != newer
            seen.add(row["invocation_id"])
        cursor = page["next_cursor"]
    assert {row[0] for row in start_rows} <= seen


def test_audit_sink_failure_prevents_dispatch(lab):
    env = child_probe(lab, """
        import sqlite3
        from chancery.state.modeb_store import ModeBTransaction
        original = ModeBTransaction.insert_call_audit
        def fail_audit(self, call):
            if call.tool == "dispatch" and call.ref is not None:
                raise sqlite3.OperationalError("offline audit storage failure")
            return original(self, call)
        ModeBTransaction.insert_call_audit = fail_audit
    """, name="audit-sink-failure")
    mcp = lab.serve(env=env)
    refused(mcp.dispatch(), "audit_unavailable")
    assert not lab.peers.events("kimi")
    assert not mcp.call("tasks")["tasks"]
