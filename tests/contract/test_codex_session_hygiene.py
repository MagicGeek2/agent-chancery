"""Visibility through the installed MCP and CLI, with isolated stdio peers."""

import json

import pytest

from mcp_cases import accepted, eventually, pages
from peers import codex_frames as frames
from v024_codex_cases import SECOND_TURN, codex_answer, final_turn, successful_plan
from chancery.policy.store import inspect_policy_state
from chancery.state.modeb_projection import select_operation
from chancery.tasks.codex_hygiene import receipt


def visibility(method="archive", *, error=None):
    return [{"recv": {"method": "thread/" + method, "params": {"threadId": frames.THREAD_ID}},
             "capture_id": method},
            {"send": {"result": {}} if error is None else {"error": {"code": error, "message": "archived"}},
             "reply_to": method}]


def saved(lab, task):
    return inspect_policy_state(lab.root, lambda _, db: receipt(select_operation(db, task)))


def test_idle_restore_rearchive(lab):
    lab.peers.plan("codex", [*successful_plan(lab, usage=["usage-first"]), *visibility()])
    lab.peers.plan("codex", [
        *frames.initialize_steps(), *visibility("unarchive"), *frames.resume_steps(lab.workspace),
        *frames.turn_steps(turn_id=SECOND_TURN), *final_turn(lab, turn_id=SECOND_TURN), *visibility(),
    ], connection=2)
    mcp = lab.serve()
    first = accepted(mcp.dispatch("codex"), "codex")
    task = first["task_id"]
    head = codex_answer(mcp, first)
    eventually(lambda: saved(lab, task), lambda s: s.get("chancery_archived"))
    usage = json.loads(mcp.call("result", task_id=task, turn_id=head["turn_id"], section="usage")["text"])
    [record] = json.loads(lab.cli("usage", "report", "--state-dir", lab.root, "--task-id", task).stdout)["records"]
    assert usage["parts"]["total_tokens"] == record["reported_settled_tokens"] > 0
    assert mcp.close() == 0
    mcp = lab.serve()
    second = accepted(mcp.call("followup", task_id=task, request_key="next", instruction="again"), "codex")
    codex_answer(mcp, second, turn_id=SECOND_TURN)
    record = eventually(lambda: saved(lab, task), lambda s: s.get("chancery_archived"))
    assert record["unarchived_at_us"] <= record["archived_at_us"]
    audit = json.loads(mcp.call("result", task_id=task, section="diagnostics")["text"])
    assert audit["codex_unarchive"]["status"] == "unarchived"
    assert audit["codex_archive"]["status"] == "archived"
    assert len(audit["codex_archive"]["response_sha256"]) == 64
    assert frames.THREAD_ID not in json.dumps(audit["codex_archive"])
    assert pages(mcp, "result", task_id=task, turn_id=head["turn_id"], limit=3)[1] == frames.FINAL_TEXT
    for replay in (False, True):
        close = mcp.call("close", task_id=task)
        assert close["native_session_closed"] and close["native_close"] == "closed", close
        assert close["replayed"] == replay
    assert mcp.close() == 0


def policy(lab, mode):
    from chancery.policy.store import publish_policy, read_file
    from chancery.state.generation import open_state

    with open_state(lab.root) as state:
        current = read_file(state.root)
        data = current.data + f'\n[codex.session_hygiene]\nmode="{mode}"\n'.encode()
        publish_policy(state, data, expected_revision=current.revision, source="policy_edit")


def completed(lab, *, extra=(), **options):
    lab.peers.plan("codex", [*successful_plan(lab), *extra])
    mcp = lab.serve()
    first = accepted(mcp.dispatch("codex", **options), "codex")
    codex_answer(mcp, first)
    return mcp, first["task_id"]


def test_cold_close(lab):
    policy(lab, "archive_on_close")
    mcp, task = completed(lab)
    assert mcp.close() == 0
    lab.peers.plan("codex", [*frames.initialize_steps(), *visibility()], connection=2)
    mcp = lab.serve()
    reply = mcp.call("close", task_id=task)
    assert reply["native_session_closed"], (reply, saved(lab, task))
    assert mcp.call("status", task_id=task)["native_close"] == "closed"
    assert mcp.close() == 0


def test_hot_close(lab):
    policy(lab, "archive_on_close")
    mcp, task = completed(lab, extra=visibility())
    assert not saved(lab, task)
    reply = mcp.call("close", task_id=task)
    assert reply["native_session_closed"], (reply, saved(lab, task))
    assert mcp.close() == 0


def legacy(lab, *args, code=0):
    command = lab.cli("codex", "archive-legacy", "--state-dir", lab.root, "--json", *args)
    assert command.returncode == code, command
    return json.loads(command.stdout)


def test_legacy(lab):
    policy(lab, "off")
    mcp, task = completed(lab)
    assert mcp.close() == 0

    def stamps():
        return {p: (p.stat().st_mtime_ns, p.stat().st_size) for p in lab.root.rglob("*")}

    before = stamps()
    plan = legacy(lab, "--dry-run")
    assert plan["candidates"] == 1 and task not in json.dumps(plan) and frames.THREAD_ID not in json.dumps(plan)
    assert plan == legacy(lab, "--dry-run")
    assert legacy(lab, "--confirm-digest", "0"*64, code=1)["code"] == "confirm_digest_mismatch"
    assert stamps() == before
    lab.peers.plan("codex", [*frames.initialize_steps(), *visibility()], connection=2)
    result = legacy(lab, "--confirm-digest", plan["confirm_digest"])
    assert result["archived"] == 1
    assert saved(lab, task)["archive_reason"] == "legacy"
    assert legacy(lab, "--dry-run")["excluded_reasons"] == {"already_archived": 1}


def test_external_archive_never_unarchived(lab):
    policy(lab, "archive_on_close")
    mcp, task = completed(lab)
    assert mcp.close() == 0
    lab.peers.plan("codex", [*frames.initialize_steps(), *visibility("resume", error=-32600)], connection=2)
    mcp = lab.serve()
    accepted(mcp.call("followup", task_id=task, instruction="test", request_key="external"), "codex")
    status = eventually(lambda: mcp.call("status", task_id=task), lambda s: s.get("state") == "failed")
    assert status["diagnostic"]["code"] == "thread_archived_externally", status
    assert "Codex App" in status["diagnostic"]["message"]
    assert mcp.close() == 0
    assert not lab.peers.received("codex", method="thread/unarchive", connection=2)


def test_keep_visible(lab):
    mcp, task = completed(lab, keep_visible=True)
    assert mcp.dispatch("codex", keep_visible=False)["code"] == "request_key_conflict"
    close = mcp.call("close", task_id=task)
    assert close["task_closed"] and not close["native_session_closed"]
    assert mcp.close() == 0
    assert not lab.peers.received("codex", method="thread/archive")
    assert legacy(lab, "--dry-run")["excluded_reasons"] == {"keep_visible": 1}


def test_off(lab):
    policy(lab, "off")
    mcp, task = completed(lab)
    assert mcp.call("close", task_id=task)["archive_status"] == "kept_visible"
    assert mcp.close() == 0
    assert not lab.peers.received("codex", method="thread/archive")
    # Normal close under mode="off" remains eligible for explicit archive-legacy (not local_only).
    plan = legacy(lab, "--dry-run")
    assert plan["candidates"] == 1 and not plan["excluded_reasons"]


def test_cold_init_timeout_marks_failed_not_outcome_unknown(lab):
    policy(lab, "off")
    mcp, task = completed(lab)
    assert mcp.close() == 0
    digest = legacy(lab, "--dry-run")["confirm_digest"]
    # Connection 2: initialize hangs (never replies) -> archive was never sent -> failed, retryable.
    lab.peers.plan("codex", [frames.initialize_steps()[0]], connection=2)
    res = legacy(lab, "--confirm-digest", digest, code=1)
    assert res["failed"] == 1
    assert saved(lab, task)["status"] == "failed"
    assert legacy(lab, "--dry-run")["candidates"] == 1
    # Connection 3: retry succeeds cleanly.
    lab.peers.plan("codex", [*frames.initialize_steps(), *visibility()], connection=3)
    res2 = legacy(lab, "--confirm-digest", digest)
    assert res2["archived"] == 1


def test_unarchive_resets_writer_flags_for_warm_resume(lab):
    from chancery.tasks.codex import CodexBinding, CodexDriver

    driver = CodexDriver.__new__(CodexDriver)
    driver._initialized = True
    driver.thread_id = frames.THREAD_ID
    driver._codex_home = str(lab.home)
    driver._writer = True
    driver.resume_attempted = True
    driver._rpc_timeout = 5.0
    driver._verify_binding = lambda _b: None
    driver._call = lambda method, params, binding, **kw: ({}, {"sha256": "0" * 64})
    driver.set_archived(CodexBinding("t1", "op1", "turn1"), frames.THREAD_ID, str(lab.home),
                        archived=False, check=lambda: None)
    assert driver._writer is False and driver.resume_attempted is False


def test_local_only_replay(lab):
    policy(lab, "archive_on_close")
    mcp, task = completed(lab)
    assert mcp.close() == 0
    for opts in (["--local-only"], []):
        result = lab.cli("close", "--state-dir", lab.root, task, "--json", *opts)
        assert result.returncode == 0, result
        reply = json.loads(result.stdout)
        assert reply["task_closed"] and reply["replayed"] == (not opts)
        assert not reply["native_session_closed"] and not reply["close_effect"]["archive_native_session"]
    assert legacy(lab, "--dry-run")["excluded_reasons"] == {"local_only": 1}


def test_unsupported_close(lab):
    policy(lab, "archive_on_close")
    mcp, task = completed(lab, extra=visibility(error=-32601))
    for _ in range(2):
        close = mcp.call("close", task_id=task)
        assert close["task_closed"] and close["archive_status"] == "unsupported"
        assert not close["native_session_closed"]
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="thread/archive")) == 1


def test_timeout_no_blind_replay(lab):
    mcp, task = completed(lab, extra=visibility()[:1])
    eventually(lambda: saved(lab, task), lambda s: s.get("status") == "outcome_unknown", timeout=9)
    assert mcp.call("status", task_id=task)["state"] == "completed"
    close = mcp.call("close", task_id=task)
    assert close["task_closed"] and close["archive_status"] == "outcome_unknown"
    assert mcp.close() == 0
    assert len(lab.peers.received("codex", method="thread/archive")) == 1


@pytest.mark.parametrize("origin,state,why", [
    ("chancery_created", "taken_over", "taken_over"),
    ("user_attached", "active", "unverified_origin"),
    ("user_owned", "active", "unverified_origin"),
])
def test_legacy_rechecks_ownership(lab, monkeypatch, origin, state, why):
    from chancery.cli import main
    from chancery.tasks import codex_legacy

    policy(lab, "off")
    mcp, task = completed(lab)
    assert mcp.close() == 0
    digest = legacy(lab, "--dry-run")["confirm_digest"]

    # Simulate ownership changing after digest validation.
    def change_then_archive(store, *args, **kwargs):
        from chancery.tasks.codex_hygiene import archive

        with store.write(task=task) as tx:
            tx._db.execute("""UPDATE operation SET facts=json_set(facts,
                '$.delegation.origin',?, '$.delegation.state',?) WHERE is_current=1""", (origin, state))
        status = archive(store, *args, **kwargs)
        assert status == "skipped"
        return status

    monkeypatch.setattr(codex_legacy, "archive", change_then_archive)

    assert main(["codex", "archive-legacy", "--state-dir", str(lab.root), "--confirm-digest", digest]) == 0
    assert legacy(lab, "--dry-run")["excluded_reasons"] == {why: 1}
    assert not lab.peers.received("codex", method="thread/archive")


def test_exclude_running(lab):
    lab.peers.plan("codex", successful_plan(lab, before_start="busy"))
    mcp = lab.serve()
    first = accepted(mcp.dispatch("codex"), "codex")
    lab.peers.wait_gate("codex", "busy")
    assert legacy(lab, "--dry-run")["excluded_reasons"] == {"unsettled": 1}
    assert not lab.peers.received("codex", method="thread/archive")
    lab.peers.release("codex", "busy")
    codex_answer(mcp, first)
    assert mcp.close() == 0


def test_unarchive_unsupported_preserves_prior_answer(lab):
    mcp, task = completed(lab, extra=visibility())
    eventually(lambda: saved(lab, task), lambda s: s.get("chancery_archived"))
    first = mcp.call("status", task_id=task)["turn_id"]
    assert mcp.close() == 0
    lab.peers.plan("codex", [*frames.initialize_steps(), *visibility("unarchive", error=-32601)], connection=2)
    mcp = lab.serve()
    accepted(mcp.call("followup", task_id=task, instruction="more", request_key="restore"), "codex")
    status = eventually(lambda: mcp.call("status", task_id=task), lambda s: s.get("state") == "failed")
    assert status["diagnostic"]["code"] == "thread_unarchive_unsupported"
    record = saved(lab, task)
    assert record["chancery_archived"] and record["status"] == "unsupported"
    assert pages(mcp, "result", task_id=task, turn_id=first)[1] == frames.FINAL_TEXT
    assert mcp.close() == 0
    assert not lab.peers.received("codex", method="thread/resume", connection=2)


def test_cli_close_and_replay(lab):
    policy(lab, "archive_on_close")
    mcp, task = completed(lab)
    assert mcp.close() == 0
    lab.peers.plan("codex", [*frames.initialize_steps(), *visibility()], connection=2)
    for replayed in (False, True):
        result = lab.cli("close", task, "--state-dir", lab.root, "--json")
        assert result.returncode == 0, result
        reply = json.loads(result.stdout)
        assert reply["native_session_closed"] and reply["replayed"] == replayed
    assert len(lab.peers.received("codex", method="thread/archive", connection=2)) == 1


def test_legacy_home_mismatch(lab):
    policy(lab, "off")
    mcp, task = completed(lab)
    assert mcp.close() == 0
    init = frames.initialize_steps()
    init[1]["send"]["result"]["codexHome"] = str(lab.home / "different")
    lab.peers.plan("codex", init, connection=2)
    digest = legacy(lab, "--dry-run")["confirm_digest"]
    assert legacy(lab, "--confirm-digest", digest, code=1)["failed"] == 1
    assert saved(lab, task)["status"] == "failed"
    assert not lab.peers.received("codex", method="thread/archive", connection=2)


def test_legacy_excludes_preexisting_local_only_close(lab):
    from chancery.state.generation import open_state

    policy(lab, "off")
    mcp, task = completed(lab)
    assert mcp.close() == 0
    # Simulate an older Mode B --local-only close before session_hygiene existed.
    with open_state(lab.root) as state:
        with state.write(task=task) as tx:
            tx._db.execute("""UPDATE operation SET facts=json_set(
                facts, '$.delegation.state', 'closed',
                '$.delegation.close_effect', json('{"archive_native_session":false,"detach_delegation":true}')
            ) WHERE is_current=1""")
    assert legacy(lab, "--dry-run")["excluded_reasons"] == {"local_only": 1}


def test_prefix_active_notification_blocks_archive(lab):
    from chancery.native.codex.connection import ReceivePrefixPending
    from chancery.tasks.codex import CodexBinding, CodexDriver, CodexError

    driver = CodexDriver.__new__(CodexDriver)
    driver._initialized = True
    driver.thread_id = frames.THREAD_ID
    driver._codex_home = str(lab.home)
    driver._active = None
    driver._thread_status = "idle"
    driver._requests = {}
    driver._error_queue = []
    driver._prompt = None
    driver._rpc_timeout = 5.0
    driver._write_timeout = 1.0
    driver._eof = False
    driver._request_seq = 0
    driver._waiting_rpc = None
    driver._response = None
    driver._receive_deadline = None
    driver._authorize_write = None
    driver._observe_write = None
    driver._sent_rpcs = {}
    driver._task = "t1"
    driver._operation = "op1"
    driver._turn = "turn1"
    driver._verify_binding = lambda _b: None
    driver._capture = lambda *a, **kw: {"seq": 1}
    from contextlib import nullcontext
    driver._owner_guard = lambda _b: nullcontext()
    written = []

    class FakeServer:
        def __init__(self):
            self.first = True

        def write_guard(self):
            return nullcontext()

        def write(self, frame, first_write_guard=None):
            if self.first:
                self.first = False
                raise ReceivePrefixPending()
            with first_write_guard():
                written.append(frame)

    driver._server = FakeServer()

    def pump(_deadline):
        driver._thread_status = "active"
        return True

    driver._pump_until = pump
    with pytest.raises(CodexError) as exc:
        driver.set_archived(CodexBinding("t1", "op1", "turn1"), frames.THREAD_ID, str(lab.home),
                            archived=True, check=lambda: None)
    assert exc.value.code == "archive_ineligible"
    assert not written


@pytest.mark.parametrize("tree,expect_unarchive", [
    ("sessions/2026/12/20", False),
    ("archived_sessions", True),
])
def test_unarchive_timeout_recovers_via_readonly_read(lab, tree, expect_unarchive):
    mcp, task = completed(lab, extra=visibility())
    eventually(lambda: saved(lab, task), lambda s: s.get("chancery_archived"))
    assert mcp.close() == 0

    # Connection 2: unarchive times out -> outcome_unknown.
    lab.peers.plan("codex", [*frames.initialize_steps(), *visibility("unarchive")[:1]], connection=2)
    mcp = lab.serve()
    accepted(mcp.call("followup", task_id=task, request_key="timeout-unarchive", instruction="try1"), "codex")
    status = eventually(lambda: mcp.call("status", task_id=task), lambda s: s.get("state") == "failed", timeout=9)
    assert status["diagnostic"]["code"] == "thread_unarchive_outcome_unknown"
    assert saved(lab, task)["status"] == "outcome_unknown"
    assert mcp.close() == 0

    # Connection 3: readonly thread/read resolves true archive state and resumes cleanly.
    read_reply = frames.frame("thread-read-result", workspace=lab.workspace, thread_id=frames.THREAD_ID)
    read_reply.pop("id")
    read_reply["result"]["thread"]["path"] = f"<CODEX_HOME>/{tree}/rollout-2026-12-20T12-34-56-{frames.THREAD_ID}.jsonl"
    read_steps = [
        {"recv": {"method": "thread/read", "params": {"threadId": frames.THREAD_ID, "includeTurns": False}},
         "capture_id": "probe_read"},
        {"send": read_reply, "reply_to": "probe_read"},
    ]
    unarchive_steps = visibility("unarchive") if expect_unarchive else []
    lab.peers.plan("codex", [
        *frames.initialize_steps(), *read_steps, *unarchive_steps, *frames.resume_steps(lab.workspace),
        *frames.turn_steps(turn_id=SECOND_TURN), *final_turn(lab, turn_id=SECOND_TURN), *visibility(),
    ], connection=3)
    mcp = lab.serve()
    recovered = accepted(mcp.call("followup", task_id=task, request_key="recover-unarchive", instruction="try2"), "codex")
    codex_answer(mcp, recovered, turn_id=SECOND_TURN)
    eventually(lambda: saved(lab, task), lambda s: s.get("chancery_archived") and s.get("status") == "archived")
    assert mcp.close() == 0
    assert bool(lab.peers.received("codex", method="thread/unarchive", connection=3)) == expect_unarchive


def test_resume_32600_non_archive_not_misclassified(lab):
    policy(lab, "archive_on_close")
    mcp, task = completed(lab)
    assert mcp.close() == 0
    not_found = [
        {"recv": {"method": "thread/resume", "params": {"threadId": frames.THREAD_ID}}, "capture_id": "resume"},
        {"send": {"error": {"code": -32600, "message": f"thread not found: {frames.THREAD_ID}"}}, "reply_to": "resume"},
    ]
    lab.peers.plan("codex", [*frames.initialize_steps(), *not_found], connection=2)
    mcp = lab.serve()
    accepted(mcp.call("followup", task_id=task, instruction="test", request_key="not-found"), "codex")
    status = eventually(lambda: mcp.call("status", task_id=task), lambda s: s.get("state") == "failed")
    assert status["diagnostic"]["code"] == "native_rpc_error", status
    assert mcp.close() == 0
