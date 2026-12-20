"""Protocol, lifecycle and host regressions through isolated Mode B entry points."""

from contextlib import closing
from io import BytesIO
import json
import shutil
from types import SimpleNamespace

import pytest

from chancery import __version__, cli
from chancery.agents.installation import COPY_MANIFEST, external_skill, verified_skill_copy
from chancery.agents.project import ProjectError
from chancery.agents.routes import program_file_identity
from chancery.api import schema, stdio
from chancery.common import ToolError
from chancery.guide import render_guide_section
from chancery.hosts import modeb_watch
from chancery.hosts.render import notification_body
from chancery.native.agy import usage_limit_warning
from chancery.native.codex.history import Answer, HistoryItem
from chancery.native.env import DelegationContext
from chancery.permissions.modeb import ToolUpdate
from chancery.state import StateError
from chancery.state.generation import open_state
from chancery.state.modeb_audit import ModeBAuditLog
from chancery.state.modeb_projection import ModeBProjection
from chancery.state.modeb_store import AuditCall, ModeBError, ModeBState, TerminalEvidence
from chancery.tasks import codex, delegation_state as ds, modeb_controller as controller, reads
from chancery.tasks.modeb import ModeBTaskService
from contract.mcp_cases import accepted
from peers.codex_frames import history_steps, terminal_turn, turn_steps
from tests.contract.test_a_setup import cli as project_cli
from tests.contract.test_modeb_agy_watch import _ref, _result, _server, _start, _watch_binding, watch_lab
from tests.contract.test_v026_user_setup import setup, setup_root, snapshot
from tests.unit.test_agy_watch_window_and_loss_count import _binding, origin
from tests.unit.test_modeb_hosts import _finish, _reserve, state
from tests.unit.test_modeb_provider import (
    _acp_answer, _open_acp, _reserve_and_bind, _task, _update, await_status, service,
)
from tests.unit.test_modeb_watch import ENV, _pending_ticket
from tests.unit.test_session_delegation_lifecycle import reserve
from tests.unit.test_v026_acp_projection import ledger, project
from tests.unit.test_v026_agy_wire import _frames
from unit.codex_service_cases import final_item, head_when, opening, serve_codex, terminal_frame


BANNER = ("\n⚠ 5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit "
          "to reset. Resets in 4h52m51s.\n")


def test_multi_final_stdio_replay_and_operation_binding(lab):
    last = final_item("Accepted")
    items = [dict(last, id="early", text="Earlier"), dict(last, id="progress", phase="commentary", text="Working"),
             last, dict(last, id="blank", text="  ")]
    lab.peers.plan("codex", [*opening(lab), *turn_steps(),
                             *history_steps(lab.workspace, items={terminal_turn()["id"]: [items]}),
                             terminal_frame(terminal_turn())])
    mcp = serve_codex(lab)
    receipt = accepted(mcp.dispatch("codex", permissions="{}"), "codex")
    repeated = mcp.dispatch("codex", permissions={})
    assert repeated["replayed"] and repeated["operation_id"] == receipt["operation_id"]
    head = head_when(mcp, receipt, lambda row: row["prompt_terminal"] and not row.get("answer_pending"))
    args = {"task_id": head["task_id"], "operation_id": head["operation_id"]}
    result = mcp.call("result", **args)
    assert result["final"] and result["text"] == "Accepted" and result["business_outcome"] == "succeeded"
    assert [ref["item_id"] for ref in result["earlier_final_answers"]] == ["early"]
    assert result["close_hint"]["task_id"] == head["task_id"]
    assert mcp.call("result", **args, turn_id=head["turn_id"])["text"] == "Accepted"
    assert mcp.call("result", **args, turn_id="other")["code"] == "binding_mismatch"
    assert mcp.call("result", **dict(args, operation_id="other"))["code"] == "binding_mismatch"
    assert mcp.close() == 0


@pytest.fixture
def acp_buffer():
    ref = SimpleNamespace(task_id="task", provider="agy")
    projection = SimpleNamespace(ref=ref, native=None)
    owner = controller.ModeBController(SimpleNamespace(state=None), ref, ".", None, None, SimpleNamespace(epoch=1))

    def retain(tool, status="completed", raw=b"update"):
        update = ToolUpdate(1, raw, {"toolCallId": tool, "status": status})
        owner._retain_update(projection, update)

    def capture(tool=None):
        method = "session/request_permission" if tool else "elicitation/create"
        params = {"toolCall": {"toolCallId": tool}} if tool else {}
        raw = json.dumps(dict(jsonrpc="2.0", id=7, method=method, params=params)).encode()
        return owner._capture_acp(projection, 200, raw)

    return owner, retain, capture


def test_long_acp_turn_preserves_active_and_new_tool_evidence(acp_buffer):
    owner, retain, capture = acp_buffer
    retain("active", "in_progress")
    for i in range(140):
        retain(str(i))
    retain("fresh", "pending")
    for tool in ("fresh", "active"):
        request = capture(tool)
        assert request.evidence_complete and len(request.updates) == 1
    assert not capture("0").evidence_complete
    assert not owner._pre_evidence_lost_unidentified
    assert owner._pre_bytes == sum(len(item.raw) for item in owner._pre_updates)


def test_long_agy_turn_can_review_and_respond_to_fresh_permission(service, lab):
    session = "agy-session"
    frames = _frames("agy-permission")
    request = next(row["message"] for row in frames if row["message"].get("method") == "session/request_permission")
    request["params"]["sessionId"] = session
    update = {"method": "session/update", "params": {"sessionId": session, "update": request["params"]["toolCall"]}}
    reply = {"id": request["id"], "result": {"outcome": {"outcome": "selected", "optionId": "allow"}}}
    lab.peers.plan("agy", [
        *_open_acp("agy", session),
        *({"send": _update(session, "tool_call_update", toolCallId=str(i), status="completed")}
          for i in range(140)),
        {"send": update}, {"send": request}, {"recv": reply, "exact": True},
        *_acp_answer(session, "continued after review"), {"gate": "keep-open"},
    ])
    task = _task(service, lab, "agy")["task_id"]
    head = await_status(service, task, lambda row: bool(row["pending_requests"]))
    with service.state.read() as db:
        delegation, = ds.project_sessions_and_delegations(db)["delegations"]
        assert delegation["in_flight"] and delegation["task_state"] == "needs_interaction"
    request, = head["pending_requests"]
    args = {"task_id": task, "request_id": request["request_id"]}
    assert service.call("result", {**args, "offset": 0})["eof"]
    result = service.call("respond", {**args, "option_id": "allow", "review_sha256": request["review_sha256"],
                                      "source_snapshot_sha256": request["source_snapshot_sha256"]})
    assert result["write_status"] == "written"
    assert await_status(service, task, lambda row: row["final"])["state"] == "completed"


def test_acp_oversized_and_byte_evictions_are_scoped(acp_buffer, monkeypatch):
    monkeypatch.setattr(controller, "RECEIVE_BYTES", 256)
    _, retain, capture = acp_buffer
    retain("huge", raw=b"x" * 257)
    retain("old", raw=b"x" * 256)
    retain("fresh")
    assert not capture("huge").evidence_complete
    assert not capture("old").evidence_complete
    assert capture("fresh").evidence_complete


@pytest.mark.parametrize("tool", [None, "", "  ", []])
def test_unidentified_eviction_blocks_only_permissions(acp_buffer, monkeypatch, tool):
    monkeypatch.setattr(controller, "RECEIVE_ITEMS", 1)
    owner, retain, capture = acp_buffer
    retain(tool)
    retain("fresh", "pending")
    assert owner._pre_evidence_lost_unidentified
    assert not capture("fresh").evidence_complete
    assert capture().evidence_complete


def test_acp_lost_tool_tracking_is_bounded(acp_buffer, monkeypatch):
    monkeypatch.setattr(controller, "RECEIVE_ITEMS", 1)
    owner, retain, capture = acp_buffer
    for i in range(4098):
        retain(str(i))
    assert len(owner._pre_evidence_lost_tools) == 4096 and owner._pre_evidence_lost_unidentified
    assert not capture("fresh").evidence_complete


def test_multi_final_evidence_conflict_and_deferred_tail():
    def item(key, text, deferred=False):
        return HistoryItem({"id": key, "type": "agentMessage", "phase": "final_answer", "text": text}, {}, deferred)

    items = {"first": item("first", "one"), "last": item("last", "", True)}
    answer = Answer()
    assert answer.resolve(items, {}, from_start=True)["deferred_item"] is items["last"]
    assert answer.resolve(items, {}, from_start=True, completed=False)["reason"] == "native_final_answer_ambiguous"
    assert answer.resolve(items, {}, from_start=True, hydrated=item("last", " "))["text"] == "one"
    conflict = answer.resolve(items, {}, from_start=True, steer_states={"id": "conflict"})
    assert conflict["reason"] == "native_final_answer_ambiguous" and conflict["answer_conflict"]
    answer.add_delta({"itemId": "last", "delta": "different"})
    resolved = answer.resolve(items, {}, from_start=True, hydrated=item("last", "two"))
    assert resolved["reason"] == "native_answer_source_conflict"
    answer.add_item(item("first", "different").item, {})
    assert answer.resolve(items, {}, from_start=True)["reason"] == "native_answer_source_conflict"


@pytest.mark.parametrize("status", ["completed", "failed", "interrupted", "cancelled", None])
def test_saved_codex_stop_requires_confirmed_completion_for_multiple_finals(status):
    turn = codex._Turn(None, "native", "client", False, saved_terminal=True)
    items = {key: HistoryItem({"id": key, "type": "agentMessage", "phase": "final_answer", "text": key}, {}, False)
             for key in ("a", "b")}
    answers = []
    driver = SimpleNamespace(
        _damaged=False, _managed_turns=False, _server=SimpleNamespace(receive_pending=lambda: False),
        _reading_answer=codex._AnswerRead(turn, None, ready=(items, {})), _finish_answer_read=None,
        _observe_steer_items=lambda *a, **kwargs: {}, _publish_answer=lambda _, answer: answers.append(answer),
    )
    if status:
        codex.CodexDriver._observe_history(driver, turn, {"status": status, "completedAt": 1}, {})
    codex.CodexDriver._advance_answer(driver)
    if status == "completed":
        assert answers[0]["text"] == "b"
    else:
        assert answers[0]["reason"] == "native_final_answer_ambiguous" and "text" not in answers[0]


@pytest.mark.parametrize("partial", [False, True])
def test_agy_quota_after_tools_preserves_failed_answer_and_usage(ledger, partial):
    def transform(messages, session, rpc):
        def chunk(text):
            return {"method": "session/update", "params": {"sessionId": session, "update": {
                "sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text}}}}

        tool = {"method": "session/update", "params": {"sessionId": session, "update": {
            "sessionUpdate": "tool_call", "toolCallId": "sample"}}}
        return ([chunk("Partial"), tool] if partial else []) + [
            chunk(BANNER[:10]), chunk(BANNER[10:]), next(message for message in messages if message.get("id") == rpc)]

    head, usage, ref = project(ledger, "agy-success", transform=transform)
    assert head["state"] == head["business_outcome"] == "failed" and not head["final"]
    assert head["terminal_basis"]["reason"] == "agy_usage_limit_reached"
    assert usage["state"] == "settled"
    result = reads.result(SimpleNamespace(state=ledger, modeb_projection=ModeBProjection(ledger)), None, ref.task_id)
    assert result["terminal_basis"]["resets_in"] == "4h52m51s"
    assert not result["final"] and result["text"] == ("Partial" if partial else "") + BANNER
    with ledger.read() as db:
        assert ds.project_sessions_and_delegations(db)["delegations"][0]["task_state"] == "failed"
    with closing(ModeBTaskService(ledger, {})) as service:
        def call(tool, **args):
            return stdio.Server._task_call(SimpleNamespace(tasks=service), tool, args, None)

        for task in (call("status", task_id=ref.task_id), call("wait", task_id=ref.task_id, seconds=0),
                     call("wait", tasks=[{"task_id": ref.task_id}], seconds=0)["completed"][0],
                     call("tasks")["tasks"][0], call("tasks", view="summary")["tasks"][0]):
            assert task["resets_in"] == task["terminal_basis"]["resets_in"] == "4h52m51s"


@pytest.mark.parametrize("notification_id", [None, "watch-id"])
def test_quota_notification_renders_only_bounded_durations(notification_id):
    item = dict(provider="agy", task_id="t", operation_id="o", turn_id="u", event="failed",
                final_reason="agy_usage_limit_reached", resets_in="4h52m51s", business_outcome="failed")
    for fits in (lambda _: True, lambda body: "source" not in body):
        frame, _ = notification_body(item, fits=fits, notification_id=notification_id)
        assert frame["resets_in"] == "4h52m51s" and frame["final_reason"] == item["final_reason"]
    for invalid in ("4h\nmessage", "9" * 40 + "h", 42):
        frame, _ = notification_body(dict(item, resets_in=invalid), fits=lambda _: True)
        assert "resets_in" not in frame


@pytest.mark.parametrize("text", ["usage limit reached", "quoting " + BANNER.strip(), BANNER + "discussion",
                                   "~~~text" + BANNER, "~~~" + BANNER + "~~~", "    " + BANNER.strip()])
def test_agy_discussion_is_not_a_terminal_banner(text):
    assert usage_limit_warning([text], {"stopReason": "end_turn"}) is None
    assert usage_limit_warning([BANNER], {"stopReason": "cancelled"}) is None
    assert usage_limit_warning(["⚠️ WEEKLY quota limit reached"], {"stopReason": "end_turn"})
    third_party = usage_limit_warning(
        ["⚠ Third-party quota reached. Please switch to Gemini models. Resets in 158h59m14s."],
        {"stopReason": "end_turn"},
    )
    assert third_party == {"reason": "agy_usage_limit_reached", "resets_in": "158h59m14s"}


def test_legacy_and_v2_lifecycle_cli(state, capsys):
    legacy = _finish(state, _reserve(state, "legacy"), "legacy", answer="legacy")
    plan = ds.new_delegation(DelegationContext(), False, 2, None, "workspace", {})
    active = reserve(state, "codex", plan)

    def close(op, code=0, *flags):
        assert cli.main(["close", "--state-dir", str(state.root), op.task_id, "--json", *flags]) == code
        return json.loads(capsys.readouterr().out)

    assert close(active, 1)["code"] == "task_in_flight"
    with state.read() as db:
        current = ds.project_sessions_and_delegations(db)["delegations"][-1]
        assert current["in_flight"] and current["task_state"] == "starting"
    current = _finish(state, active, "current", answer="done")
    with state.read() as db:
        old, new = ds.project_sessions_and_delegations(db)["delegations"]
        assert old["state"] == "historical" and not old["in_flight"] and old["task_id"] == legacy.task_id
        assert new["state"] == "active" and not new["in_flight"] and new["task_id"] == current.task_id
        assert new["business_outcome"] == "succeeded" and new["workspace"] == "workspace"
        assert new["accepted_at"].endswith("Z") and new["task_state"] == old["task_state"] == "completed"
    receipt = close(current)
    replay = close(current, 0, "--local-only")
    assert receipt["task_closed"] and replay["replayed"] and receipt["close_effect"]["archive_native_session"]
    persisted = ModeBProjection(state).status(current.task_id)["close_effect"]
    assert receipt["close_effect"] == replay["close_effect"] == persisted
    service = SimpleNamespace(state=state, modeb_projection=ModeBProjection(state))
    assert "close_hint" not in reads.result(service, None, current.task_id)
    with pytest.raises(ToolError) as mismatch:
        reads.result(service, None, current.task_id, operation_id=legacy.operation_id)
    assert mismatch.value.code == "binding_mismatch"
    user = _finish(state, reserve(state, "dsh", dict(plan, origin="user_owned")), "user", answer="user")
    assert "close_hint" not in reads.result(service, None, user.task_id)
    assert not close(user)["close_effect"]["archive_native_session"]
    assert not close(legacy, 0, "--local-only")["close_effect"]["archive_native_session"]


def test_cli_close_respects_takeover_even_with_original_origin(state, capsys):
    plan = ds.new_delegation(DelegationContext(), False, 2, None, "workspace", {})
    plan.update(state="taken_over", origin="chancery_created")
    ref = _finish(state, reserve(state, "dsh", plan), "taken", answer=None)
    assert cli.main(["close", "--state-dir", str(state.root), ref.task_id, "--json"]) == 0
    assert not json.loads(capsys.readouterr().out)["close_effect"]["archive_native_session"]
    head = ModeBProjection(state).status(ref.task_id)
    assert head["delegation"]["state"] == "taken_over" and not head["close_effect"]["archive_native_session"]


def test_cli_malformed_lease_fails_closed_with_json(state, capsys):
    ref = _finish(state, _reserve(state, "broken"), "broken", answer="done")
    with state.write() as tx:
        tx._db.execute("UPDATE task SET head=json_set(head,'$.lease.token','invalid') WHERE task_id=?", (ref.task_id,))
    assert cli.main(["close", "--state-dir", str(state.root), ref.task_id, "--json"]) == 1
    captured = capsys.readouterr()
    assert not captured.err and json.loads(captured.out)["code"] == "state_unavailable"
    with state.read() as db:
        assert ds.project_sessions_and_delegations(db)["delegations"][0]["state"] != "closed"


@pytest.mark.parametrize("exc", [StateError("state"), ModeBError("owner_conflict", "lease")])
def test_cli_close_json_errors(monkeypatch, capsys, exc):
    def fail(*args, **kwargs):
        raise exc

    monkeypatch.setattr("chancery.control.close_task", fail)
    assert cli.main(["close", "--state-dir", ".", "task", "--json"]) == 1
    captured = capsys.readouterr()
    assert not captured.err and json.loads(captured.out)["code"] == getattr(exc, "code", "state_unavailable")


def test_cli_close_json_parser_error(capsys):
    assert cli.main(["close", "--json"]) == 2
    assert json.loads(capsys.readouterr().out)["code"] == "invalid_params"


def test_operation_id_reads_an_earlier_turn_without_suggesting_close(state):
    ref, native, lease, claim = _reserve_and_bind(state)
    with claim, lease:
        with state.write() as tx:
            tx.record_terminal(ref, TerminalEvidence("completed", native, {"reason": "completed"}), outcome="succeeded")
            tx.publish_answer(ref, "original")
        current, _, _, _ = _reserve_and_bind(state, suffix="two", task=ref.task_id, lease=lease,
                                              epoch=native.owner_epoch, prompt_seq=2)
        service = SimpleNamespace(state=state, modeb_projection=ModeBProjection(state))
        result = reads.result(service, None, ref.task_id, operation_id=ref.operation_id)
        assert result["turn_id"] == ref.turn_id and result["text"] == "original"
        assert "close_hint" not in result
        with pytest.raises(ToolError) as mismatch:
            reads.result(service, None, ref.task_id, operation_id=ref.operation_id, turn_id=current.turn_id)
        assert mismatch.value.code == "binding_mismatch"


def test_normalize_only_structured_fields_and_strict_validation():
    args = dict(provider="codex", workspace=".", instruction='{"text":123}', context="[]", request_key="{}",
                permissions='{"sandbox":"read-only"}', delegation_options=json.dumps({"lead_decisions": '["yes"]'}),
                conditions='["ok"]', model="{}")
    normalized = schema.normalize_arguments("dispatch", args)
    assert normalized == dict(args, permissions={"sandbox": "read-only"}, delegation_options={"lead_decisions": ["yes"]},
                              conditions=["ok"])
    assert args["conditions"] == '["ok"]'
    schema.validate("dispatch", args)
    schema.validate("wait", {"tasks": json.dumps([json.dumps({"task_id": "task"})])})
    assert schema.normalize_arguments("respond", {"content": '{"text":"[]"}'})["content"] == {"text": "[]"}
    assert schema.normalize_arguments("result", {"source_ref": '{"id":"a"}'})["source_ref"] == {"id": "a"}
    for value in ("{bad", "[]", "null", '{"sandbox":"invalid"}'):
        with pytest.raises(ToolError) as exc:
            schema.validate("dispatch", dict(args, permissions=value))
        assert exc.value.code == "invalid_params"


def test_no_version_advice_without_drift(monkeypatch):
    monkeypatch.setattr(stdio, "_installed_version", lambda: __version__)
    monkeypatch.setattr(stdio, "read_policy_writer_version", lambda _: None)
    for code in ("invalid_params", "unknown_tool"):
        body = {"code": code, "reason": "unknown_field", "message": "Invalid field"}
        assert stdio._version_error(body, None) == body
    monkeypatch.setattr(stdio, "_installed_version", lambda: None)
    assert "reconnect" in stdio._version_error(body, None)["message"]


def test_calls_filter_before_paging_and_latest_failure(state):
    schema.validate("info", {"section": "guide"})
    assert not stdio._requires_identity("info", {"section": "guide"})
    assert stdio._requires_identity("info", {"section": "agents"})
    schema.validate("info", {"section": "calls", "include_probes": True})
    with pytest.raises(ToolError):
        schema.validate("info", {"section": "guide", "include_probes": False})
    guide = render_guide_section()
    assert guide["version"] == __version__ and guide["read_only"] and guide["workflow"]
    with state.write() as tx:
        for i, tool in enumerate(("dispatch", "followup", "agent_program_probe"), 1):
            tx.publish_new_call_audit(AuditCall(str(i), "test", tool, provider="agy"), {"code": "failure"},
                                      classification="failure", failure_ns=i)
    audit = ModeBAuditLog(state)
    audit.start()
    try:
        first = audit.page("agy", None, 1)
        assert first["records"][0]["tool"] == first["latest_audit_failure"]["tool"] == "followup"
        assert audit.page("agy", first["next_cursor"], 1)["records"][0]["tool"] == "dispatch"
        assert audit.page(None, None, 1, include_probes=True)["records"][0]["tool"] == "agent_program_probe"
    finally:
        audit.close(2)


def test_shim_identity_tracks_link_and_contents(tmp_path):
    target = tmp_path / "wrapper"
    target.write_text("exec program-one")
    link = tmp_path / "command"
    link.symlink_to(target)
    before = program_file_identity(link)
    alias = tmp_path / "next"
    alias.hardlink_to(target)
    link.unlink()
    link.symlink_to(alias)
    after = program_file_identity(link)
    assert before and after and before != after
    target.write_text("exec program-two")
    assert program_file_identity(link) != after
    program = tmp_path / "program"
    program.write_text("v1")
    target.write_text(f'exec "{program}" "$@"')
    version = program_file_identity(link)
    program.write_text("v2 updated")
    assert program_file_identity(link) != version


def test_unreadable_shim_keeps_stat_identity(tmp_path, monkeypatch):
    def deny(*args):
        raise PermissionError()

    program = tmp_path / "executable"
    program.write_bytes(b"shim")
    monkeypatch.setattr("chancery.agents.routes.open", deny, raising=False)
    identity = program_file_identity(program)
    program.write_bytes(b"updated")
    assert identity and program_file_identity(program) != identity


def test_external_skill_resolves_both_install_aliases(tmp_path):
    install = tmp_path / "install"
    install.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(install)
    for root, target in ((alias, install), (install, alias)):
        link = tmp_path / (root.name + "-skill")
        link.symlink_to(target / "current/share/skills/agent-chancery")
        assert external_skill(link, root) is None


def test_control_and_close_executable(default_lab):
    lab = default_lab
    with open_state(lab.root) as store:
        ref = _finish(store, _reserve(store, "legacy"), "legacy", answer="done")
    args = ("--state-dir", lab.root, "--json")
    before = lab.cli("control", *args)
    assert before.returncode == 0, before.stderr
    assert json.loads(before.stdout)["delegations"][0]["state"] == "historical"
    closed = lab.cli("close", *args, ref.task_id, "--local-only")
    assert closed.returncode == 0 and json.loads(closed.stdout)["task_closed"], closed.stderr
    after = lab.cli("control", *args)
    assert json.loads(after.stdout)["delegations"][0]["state"] == "closed"


def test_late_hook_process_delivers_and_origin_reads_once(watch_lab):
    server = _server(watch_lab, 101)
    receipt = server.dispatch(key="late-binding")
    with ModeBState.open(watch_lab.root) as state:
        _finish(state, _ref(receipt), "late", answer="done")
        event = _result(_start(watch_lab, receipt, 101, "first"))
        assert event["event"] == "completed" and event["final"]
        assert server.call("wait", **event["read"]["arguments"])["ref"] == event["ref"]
        binding = _watch_binding(state, receipt)
        assert binding["watch_loss_count"] == 0 and binding["watch_last_exit"]["reason"] == "event_delivered"
        with state.read() as db:
            assert db.execute("SELECT count(*) FROM call_audit WHERE tool='watch_delivery'").fetchone()[0] == 1


@pytest.mark.parametrize("missing", [False, True])
def test_delayed_watch_prioritizes_terminal_and_preserves_claim(state, origin, missing):
    op = _reserve(state, "delayed")
    ticket = _pending_ticket(state, op, "agy", origin)
    with state.write() as tx:
        state.notification_store.publish_event(tx, op, "diagnostic", "old", {"reason": "pending"})
    ref = _finish(state, op, "delayed", answer=None if missing else "done")
    if missing:
        with state.write() as tx:
            tx._db.execute("DELETE FROM delivery WHERE event_key='completed' AND state='event'")

    def watch(secret, env):
        out = BytesIO()
        assert modeb_watch.run_ticket(state.root, ticket + "." + secret, out, environ=env) == 0
        return json.loads(out.getvalue())

    assert watch("invalid", ENV)["state"] == "watch_binding_unverified"
    with state.read() as db:
        assert db.execute("SELECT state FROM subscription").fetchone()[0] == "pending_binding"
    frame = watch("proof", ENV)
    assert frame["event"] == "completed" and frame["ref"]["turn_id"] == ref.turn_id
    assert frame["final"] == (not missing)
    assert watch("proof", dict(ENV, ANTIGRAVITY_CONVERSATION_ID="different"))["state"] == "watch_binding_unverified"
    assert _binding(state, ticket)["watch_loss_count"] == 0
    with state.read() as db:
        assert db.execute("SELECT count(*) FROM delivery WHERE state='host_received'").fetchone()[0] == 1


@pytest.mark.parametrize("scope", ["user", "project"])
@pytest.mark.parametrize("skip", [True, False])
def test_setup_skips_or_respects_external_manager(setup_root, scope, skip):
    home, project_dir, root, install, env = setup_root
    env.pop("CHANCERY_CALLEE_SUBPROCESS", None)
    managed = (home if scope == "user" else project_dir) / ".agents/skills/agent-chancery"
    external = home / "external-skill"
    external.mkdir()
    (external / "SKILL.md").write_text("External")
    managed.parent.mkdir(parents=True)
    managed.symlink_to(external)
    flags = ["--client", "codex"] + (["--skip-skills"] if skip else [])
    if scope == "user":
        done, report = setup(setup_root, *flags)
        assert done.returncode == 0, report
        item = report["clients"]["codex"]["skill"]
        if skip:
            assert not managed.with_name("chancery-review").exists()
    else:
        done, report = project_cli(project_dir, env, "setup", "--state-dir", root, "--install-dir", install,
                                   "--cc-switch", "no", *flags)
        assert done.returncode == 0, report
        item = report["skill_installation"]
    assert item == ({"status": "skipped", "reason": "skip_skills_requested"} if skip else
                    {"status": "external_managed", "path": str(managed), "target": str(external)})
    assert managed.readlink() == external and (external / "SKILL.md").read_text() == "External"


def test_agy_local_copy_migration_repeat_and_drift(setup_root):
    home, _, _, install, env = setup_root
    env.pop("CHANCERY_CALLEE_SUBPROCESS", None)
    binary = home.parent / "bin/agy"
    binary.write_text("#!/bin/sh\necho 1.5.23\n")
    binary.chmod(0o700)
    directory = home / ".gemini/config/skills"
    directory.mkdir(parents=True)
    primary = directory / "agent-chancery"
    primary.symlink_to(install / "current/share/skills/agent-chancery")
    done, report = setup(setup_root, "--client", "agy")
    assert done.returncode == 0, report
    for name in ("agent-chancery", "chancery-review"):
        path = directory / name
        assert not path.is_symlink() and verified_skill_copy(path)
        assert (path / COPY_MANIFEST).is_file()
        assert all(not child.is_symlink() for child in path.rglob("*"))
    done, repeated = setup(setup_root, "--client", "agy")
    assert done.returncode == 0 and not repeated["files_changed"], repeated
    (install / "current/share/skills/agent-chancery/SKILL.md").write_text("updated")
    done, updated = setup(setup_root, "--client", "agy")
    assert done.returncode == 0 and verified_skill_copy(primary)["SKILL.md"] == b"updated", updated
    (primary / "SKILL.md").write_text("local changes")
    done, refused = setup(setup_root, "--client", "agy")
    assert done.returncode and refused["clients"]["agy"]["status"] == "needs_review"
    assert (primary / "SKILL.md").read_text() == "local changes"


@pytest.mark.parametrize("concurrent_edit", [False, True])
def test_agy_copy_rollback(setup_root, monkeypatch, capsys, concurrent_edit):
    from chancery import setup as installer

    home, project_dir, root, install, env = setup_root
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    binary = home.parent / "bin/agy"
    binary.write_text("#!/bin/sh\nexit 0\n")
    binary.chmod(0o700)
    first = home / ".gemini/config/skills/agent-chancery"
    second = first.with_name("chancery-review")
    shutil.copytree(install / "current/share/skills/agent-chancery", first)
    before = snapshot(first)
    config = home / ".gemini/config/mcp_config.json"
    config.write_text("{}")

    def reject(*args, **kwargs):
        assert verified_skill_copy(first) and verified_skill_copy(second)
        if concurrent_edit:
            config.write_text('{"external": true}')
        raise ProjectError("readback rejected")

    monkeypatch.setattr(installer, "self_check", reject)
    code = cli.main(["setup", "--scope", "user", "--client", "agy", "--install-dir", str(install),
                     "--state-dir", str(root), "--project", str(project_dir), "--backup-legacy-skill", str(first)])
    result = json.loads(capsys.readouterr().out)
    assert code == 1 and result["clients"]["agy"]["readback"]["reason"] == "readback rejected"
    assert result["recovery_pending"] == ([str(config)] if concurrent_edit else [])
    assert snapshot(first) == before and not second.exists() and not result["skill_backups"]
    assert json.loads(config.read_text()) == ({"external": True} if concurrent_edit else {})


def test_taken_over_and_persisted_close_effect_stay_consistent_across_mcp_and_cli(tmp_path):
    from chancery.tasks.delegation_contract import SessionDelegationLink

    taken = SessionDelegationLink("sess-1", "chancery_created", "del-1", "user", state="taken_over")
    assert taken.close_effect()["archive_native_session"] is False

    row = {
        "task_id": "t-1",
        "session_scope": json.dumps(["dsh", "route", "sess-1"]),
        "startup": json.dumps({"settings": {"origin": "chancery_created"}}),
        "head": json.dumps({"closed": True}),
        "active": 0,
        "facts": json.dumps({"delegation": {
            "origin": "chancery_created",
            "state": "closed",
            "deliver_to": "lead",
            "close_effect": {
                "delegation_id": "t-1",
                "session_id": "sess-1",
                "origin": "chancery_created",
                "detach_delegation": True,
                "archive_native_session": False,
            },
        }}),
    }
    assert ds.session_link(row).close_effect()["archive_native_session"] is False


def test_acp_update_drops_malformed_tool_update_fail_closed(acp_buffer):
    from types import SimpleNamespace

    owner, retain, capture = acp_buffer
    owner._terminal = set()
    pending = capture("pending-1")
    pending.ref = SimpleNamespace(provider="agy", operation_id="op-1")
    assert pending.evidence_complete is True
    owner._callbacks["req-1"] = (pending, None)

    received = []
    projection = SimpleNamespace(
        ref=pending.ref,
        native=pending.native,
        progress={},
        summary=SimpleNamespace(through_seq=0, advance=lambda seq: None),
        receive=lambda seq, event, activity=None: received.append((seq, event)),
        publish_live=lambda: None,
    )
    malformed = {"sessionUpdate": "tool_call_update", "toolCallId": "", "status": "in_progress"}
    owner._acp_update(projection, 99, json.dumps(malformed).encode("utf-8"), malformed)
    assert owner._pre_evidence_lost_unidentified is True
    assert pending.evidence_complete is False
    assert capture("fresh-after-malformed").evidence_complete is False


def test_external_skill_handles_symlink_loop_without_raising(tmp_path):
    from chancery.agents.installation import external_skill

    loop_a = tmp_path / "loop-a"
    loop_b = tmp_path / "loop-b"
    loop_a.symlink_to(loop_b)
    loop_b.symlink_to(loop_a)
    result = external_skill(loop_a, tmp_path / "install")
    assert result is not None and result["status"] == "external_managed"
