"""Task pagination and deadline-bound observations on a Mode B snapshot."""

from contextlib import closing, contextmanager, nullcontext
from dataclasses import asdict
import subprocess
import sys
from time import time_ns
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from chancery.common import ToolError, dumps
from chancery.native import encode
from chancery.native.codex.callbacks import ELICITATION, decode_callback
from chancery.permissions.modeb import CallbackCapture
from chancery.state.capacity import SchedulingCaller
from chancery.state.generation import open_state
from chancery.state.modeb_projection import native_binding, turn_record
from chancery.state.modeb_store import TerminalEvidence
from chancery.tasks import reads
from chancery.tasks.modeb import ModeBTaskService
from tests.fixtures.modeb_tasks import recorded_task
from tests.unit.test_modeb_cli_inspectors import _bind, _reserve


def caller(key="mine"):
    return SchedulingCaller("claude", key, "connection", connection_key=key)


def audit(key="mine"):
    return SimpleNamespace(scheduling=caller(key), caller=SimpleNamespace(family="claude"))


def hold(service, name, provider="kimi", *, owner="mine"):
    return recorded_task(service.state, name, provider, caller=caller(owner))


def _live(refs, *, advance=0, epoch=1):
    return lambda ref: {"epoch": epoch, "through_seq": advance, "progress": {}} if ref in refs else None


def callback(service, ref, kind="question", *, snapshot=True):
    with service.state.read() as db:
        native = native_binding(turn_record(db, ref))
    codex = None
    form = {"mode": "form", "message": "Choose", "requestedSchema": {"type": "object", "properties": {}}}
    if ref.provider == "codex":
        method = ELICITATION
        params = {**form, "threadId": native.session_id, "serverName": "fixture"}
        codex = decode_callback(method, params, None)
    elif kind == "question":
        method, params = "elicitation/create", {**form, "sessionId": native.session_id}
    else:
        method, params = "session/request_permission", {"sessionId": native.session_id,
            "toolCall": {"toolCallId": "tool-1", "title": "Open fixture"},
            "options": [{"optionId": "allow", "kind": "allow_once", "name": "Allow"}]}
    frame = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    capture = CallbackCapture(ref, native, 8, encode(frame), frame, "workspace", kind=kind, codex=codex)
    retaining = nullcontext() if snapshot else patch("chancery.state.modeb_store._retain_snapshot",
                                                    side_effect=PermissionError("Injected unavailable snapshot"))
    with retaining, service.state.write(task=ref) as tx:
        assert (capture.record(tx) is not None) is snapshot


def release(service, ref):
    with service.state.write(task=ref) as tx:
        (op,) = tx._db.execute("SELECT id FROM operation WHERE operation_id=?", (ref.operation_id,)).fetchone()
        tx._db.execute("UPDATE operation SET active=0 WHERE id=?", (op,))
        tx._db.execute("""
            UPDATE capacity SET state='released',released_us=?,basis='native_terminal',proof='{}' WHERE op=?
        """, (time_ns() // 1000, op))


@pytest.fixture
def service(tmp_path):
    with open_state(tmp_path / "state") as state, closing(ModeBTaskService(state, {})) as service:
        yield service


@pytest.mark.parametrize(("kind", "state"), [("question", "waiting_for_user"), ("permission", "waiting_for_approval")])
def test_active_filter_pages_current_held_operations_and_scopes(service, monkeypatch, kind, state):
    waiting = hold(service, "waiting")
    callback(service, waiting, kind)
    uncertain = hold(service, "held-unknown")
    with service.state.write(task=uncertain) as tx:
        tx._db.execute("UPDATE action SET phase='unknown' WHERE op=(SELECT id FROM operation WHERE operation_id=?)",
                       (uncertain.operation_id,))
        tx._db.execute("UPDATE capacity SET state='held_unknown' WHERE op=(SELECT id FROM operation WHERE operation_id=?)",
                       (uncertain.operation_id,))
    foreign = hold(service, "other-caller", owner="other")
    dsh = hold(service, "dsh", "dsh")
    codex = hold(service, "codex", "codex")
    for i in range(23):
        recorded_task(service.state, f"finished-{i}", terminal="completed", answer="finished")
    monkeypatch.setattr(service.modeb_projection, "live", _live({waiting, uncertain, foreign, codex, dsh}))

    recent = reads.tasks_page(service)
    assert len(recent["tasks"]) == 20
    assert all(row["state"] == "completed" and "attention" not in row for row in recent["tasks"])
    active = reads.tasks_page(service, state_filter="active")
    assert [row["operation_id"] for row in active["tasks"]] == [
        ref.operation_id for ref in (codex, dsh, foreign, uncertain, waiting)
    ]
    assert active["tasks"][-1]["state"] == state

    opts = {"provider": "kimi", "scope": "mine", "state_filter": "active", "limit": 1, "audit": audit()}
    first = reads.tasks_page(service, **opts)
    assert first["scope_basis"] == "connection"
    assert first["tasks"][0]["attention"] == {"category": "send_unconfirmed", "reason": "native_prompt_send_unknown"}
    cursor = first["next_cursor"]
    second = reads.tasks_page(service, cursor=cursor, **opts)
    assert [row["operation_id"] for row in second["tasks"]] == [waiting.operation_id] and not second["next_cursor"]
    summary = reads.tasks_page(service, view="summary", **opts)
    assert summary["next_cursor"] == cursor and summary["scope_basis"] == first["scope_basis"]
    assert summary["tasks"][0]["attention"] == first["tasks"][0]["attention"]
    for mismatch in ({"provider": "dsh"}, {"scope": "all"}, {"audit": audit("other")}, {"state_filter": "all"}):
        with pytest.raises(ToolError) as error:
            reads.tasks_page(service, cursor=cursor, **(opts | mismatch))
        assert error.value.code == "invalid_cursor"


def test_active_head_requires_usable_callback_review(service, monkeypatch):
    ref = hold(service, "waiting")
    callback(service, ref, snapshot=False)
    monkeypatch.setattr(service.modeb_projection, "live", _live({ref}))
    [head] = reads.tasks_page(service, state_filter="active")["tasks"]
    assert not head["pending_requests"][0]["respondable"]
    summary, = reads.tasks_page(service, view="summary")["tasks"]
    assert summary["attention"] == head["attention"] and summary["state"] == head["state"]
    release(service, ref)
    assert reads.tasks_page(service, state_filter="active")["tasks"] == []


@pytest.mark.parametrize("provider", ["kimi", "agy"])
def test_historical_terminal_pending_requests_ignore_current_connection(service, monkeypatch, provider, tmp_path):
    first = recorded_task(service.state, "historical", provider, workspace=tmp_path, terminal="completed", answer="original")
    follow = _reserve(service.state, "followup", tmp_path, provider=provider, task=first.task_id)
    with _bind(service.state, follow, home="home", sequence=2, phase="sent") as (current, _, _):
        callback(service, current)
        monkeypatch.setattr(service.modeb_projection, "live", _live(set()))
        [before] = service.wait(None, tasks=[asdict(first)], seconds=0)["completed"]
        monkeypatch.setattr(service.modeb_projection, "live", _live({current}, epoch=2))
        views = service.wait(None, tasks=[asdict(first), asdict(current)], seconds=0)
        [after] = views["completed"]
        [active] = views["needs_interaction"]
        assert active["operation_id"] == current.operation_id
        assert before == after and after["prompt_terminal"] and after["pending_requests"] == []


@pytest.mark.parametrize("provider", ["kimi", "agy"])
def test_historical_nonterminal_acp_without_connection_reports_pending_requests_limitation(service, monkeypatch, provider):
    original = hold(service, "original", provider)
    callback(service, original)
    release(service, original)
    follow = _reserve(service.state, "followup", "workspace", provider=provider, task=original.task_id)
    with _bind(service.state, follow, home="home", sequence=2, phase="sent") as (current, _, _):
        monkeypatch.setattr(service.modeb_projection, "live", _live({current}, epoch=2))
        [head] = service.wait(None, tasks=[asdict(original)], seconds=0)["unknown"]
    assert head["operation_id"] == original.operation_id
    assert not head["prompt_terminal"] and not head["attached"]
    assert head["pending_requests_limitation"] == "original_native_connection_unobservable"
    assert "pending_requests" not in head


def test_mixed_active_cursor_survives_capacity_release(service):
    refs = [hold(service, f"mixed-{i}", "codex" if i % 2 else "kimi") for i in range(8)]
    cursor, next_rows = None, []
    while True:
        page = reads.tasks_page(service, limit=1, state_filter="active", cursor=cursor)
        assert len(page["tasks"]) == 1
        row, = page["tasks"]
        next_rows.append(row["task_id"])
        cursor = page["next_cursor"]
        if row["task_id"] == refs[-1].task_id:
            release(service, refs[-1])
            release(service, refs[-2])
        if cursor is None:
            break
    assert next_rows == [ref.task_id for ref in reversed([*refs[:-2], refs[-1]])]


def test_task_summary_uses_bound_configuration_and_answer_evidence(service):
    ref = recorded_task(service.state, "configured", "kimi", terminal="completed", answer="reviewed",
                        selection={"label": "Review", "settings": {"resolved": {
                            "model": "requested-model", "reasoning_effort": "high",
                        }}})
    with service.state.write(task=ref) as tx:
        conn = tx._db.execute("SELECT connection_id FROM turn WHERE turn_id=?", (ref.turn_id,)).fetchone()[0]
        effective = {"v": 1, "effective": {"model": {
            "value": "observed-model", "source": "acp_config_readback", "level": "server_reported",
            "observed_us": time_ns() // 1000, "native_ref": {"operation_id": ref.operation_id, "connection_id": conn},
        }}}
        tx._db.execute("UPDATE turn SET config=? WHERE turn_id=?", (dumps(effective), ref.turn_id))
    [summary] = reads.tasks_page(service, view="summary")["tasks"]
    assert summary["label"] == "Review"
    assert (summary["model"], summary["reasoning_effort"], summary["config_source"]) == ("observed-model", "high", "mixed")
    assert (summary["model_source"], summary["reasoning_effort_source"]) == ("effective", "requested")
    assert summary["final"] and summary["answer_characters"] == 8 and summary["duration_seconds"] == 12


def test_task_summary_keeps_unicode_blank_codex_answer_unseparated(lab):
    from tests.contract.mcp_cases import eventually
    from tests.contract.v024_cases import connect
    from tests.contract.v024_codex_cases import begin_codex, successful_plan

    original_text = "\u2003  "
    lab.peers.plan("codex", successful_plan(lab, text=original_text))
    mcp = connect(lab, codex=True)
    receipt, _ = begin_codex(mcp, lab)
    task_id = receipt["task_id"]
    head = eventually(lambda: mcp.call("status", task_id=task_id),
                      lambda row: row["prompt_terminal"] and not row.get("answer_pending"))
    assert head["terminal_kind"] == "completed" and head["final"] is False
    for view in ("full", "summary"):
        [row] = mcp.call("tasks", view=view)["tasks"]
        assert row["turn_id"] == head["turn_id"] and row["operation_id"] == head["operation_id"]
        assert row["prompt_terminal"] is True and row["final"] is False


@pytest.mark.parametrize("change", ["none", "local_ready", "disconnect", "recovery_due", "cross_process_at_deadline", "stop"])
def test_wait_rebuilds_on_changed_head_and_checks_deadline(service, monkeypatch, change):
    ref = hold(service, "waiting", "codex" if change == "recovery_due" else "kimi")
    if change == "local_ready":
        callback(service, ref, snapshot=False)
    seen, clock = [], [0]
    live = {ref}
    scheduled = []

    def live_view(wanted):
        view = _live(live)(wanted)
        if view is not None and change == "local_ready" and clock[0] < 4:
            view["native_unframed"] = True
        return view

    monkeypatch.setattr(service.modeb_projection, "live", live_view)
    if change == "recovery_due":
        monkeypatch.setattr(service, "_observe_history", lambda item, **_: scheduled.append((clock[0], item["turn_id"])))

    def advance(version, remaining):
        clock[0] += 1
        if change == "local_ready" and clock[0] == 4:
            callback(service, ref)
            service.changed()
        elif change == "disconnect" and clock[0] == 4:
            live.clear()
        elif change == "recovery_due" and clock[0] == 4:
            with service.state.read() as db:
                native = native_binding(turn_record(db, ref))
            with service.state.write(task=ref) as tx:
                tx.record_terminal(ref, TerminalEvidence("interrupted", native, {
                    "source": "process", "event": "original_native_process_exit", "native_state": "interrupted",
                }), outcome="unknown")
        elif change == "cross_process_at_deadline" and clock[0] == 8:
            subprocess.run([sys.executable, "-c", """
import json
import sys
from types import SimpleNamespace
from chancery.state.generation import open_state
from chancery.state.modeb_store import Ref
from tests.unit.test_v028_task_reads import callback

with open_state(sys.argv[1]) as state:
    callback(SimpleNamespace(state=state), Ref(**json.loads(sys.argv[2])))
""", str(service.state.root), dumps(asdict(ref))], check=True, capture_output=True, timeout=10)
        elif change == "stop" and clock[0] == 3:
            service.stop_observing()

    original = service.modeb_projection.head

    def trace(*args, **kwargs):
        seen.append(clock[0])
        return original(*args, **kwargs)

    monkeypatch.setattr(service, "clock", lambda: clock[0])
    monkeypatch.setattr(service, "_await_change", advance)
    monkeypatch.setattr(service.modeb_projection, "head", trace)
    mixed = change in {"cross_process_at_deadline", "stop"}
    target = {"tasks": [asdict(ref)]} if mixed else {"task_id": ref.task_id}
    result = service.wait(None, seconds=8, **target)
    assert seen == {"local_ready": [0, 4], "disconnect": [0, 4], "recovery_due": [0, 4], "stop": [0, 3]}.get(change, [0, 8])
    if change == "none":
        assert result["wait_timed_out"]
    elif change == "stop":
        assert result["observation_stopped"] and not result["wait_timed_out"] and seen[-1] == 3
    elif change == "disconnect":
        assert result["state"] == "unknown" and not result["attached"]
    elif change == "recovery_due":
        assert scheduled == [(4, ref.turn_id)]
        assert result["prompt_terminal"] and result["business_outcome"] == "unknown" and not result["final"]
    elif change == "local_ready":
        assert result["state"] == "waiting_for_user" and not result["wait_timed_out"]
    else:
        assert result["needs_interaction"][0]["state"] == "waiting_for_user" and not result["wait_timed_out"]


def test_mixed_wait_reopens_snapshot_when_deadline_passes_between_refs(service, monkeypatch):
    first, second = hold(service, "first", "dsh"), hold(service, "second")
    clock = [0]
    monkeypatch.setattr(service.modeb_projection, "live", _live({first, second}))
    monkeypatch.setattr(service, "clock", lambda: clock[0])
    def advance(*_):
        clock[0] = .9
        service.changed()

    monkeypatch.setattr(service, "_await_change", advance)
    head = service.modeb_projection.head

    def cross_deadline(db, row, **kwargs):
        result = head(db, row, **kwargs)
        if row["task_id"] == first.task_id and clock[0] == .9:
            clock[0] = 1.01
            callback(service, second)
        return result

    monkeypatch.setattr(service.modeb_projection, "head", cross_deadline)
    groups = service.wait(None, tasks=[asdict(first), asdict(second)], seconds=1)
    [waiting] = groups["needs_interaction"]
    assert (waiting["operation_id"], waiting["state"]) == (second.operation_id, "waiting_for_user")
    assert not groups["wait_timed_out"]


@pytest.mark.parametrize("prior", [False, True], ids=["expired-on-entry", "prior-observation"])
def test_mixed_wait_final_snapshot_retains_unread_refs_when_budget_expires(service, monkeypatch, prior):
    refs = [hold(service, name, "dsh") for name in ("first", "second", "third")]
    clock, rebuilt = [0], []
    monkeypatch.setattr(service.modeb_projection, "live", _live(set(refs)))
    monkeypatch.setattr(service, "clock", lambda: clock[0])
    monkeypatch.setattr(service, "_await_change", lambda *_: clock.__setitem__(0, 1))
    head = service.modeb_projection.head

    def slow_final(*args, **kwargs):
        result = head(*args, **kwargs)
        if clock[0] >= int(prior):
            rebuilt.append(result["task_id"])
            clock[0] += .26
        return result

    monkeypatch.setattr(service.modeb_projection, "head", slow_final)
    groups = service.wait(None, tasks=list(map(asdict, refs)), seconds=int(prior))
    assert rebuilt == [refs[0].task_id] and groups["wait_timed_out"]
    missed = [row for row in groups["unknown"] if row["reason"] == "deadline_before_read"]
    assert [row["task_id"] for row in missed] == [ref.task_id for ref in refs[1:]]
    assert [row.get("last_observed_state") for row in missed] == ["running" if prior else None] * 2


def test_full_task_pages_match_individual_status_and_keep_sql_bounded(service, monkeypatch):
    refs = [hold(service, f"retained-{i}", "codex" if i % 2 else "kimi", owner="other" if i < 3 else "mine")
            for i in range(25)]
    for ref in refs:
        callback(service, ref)
    monkeypatch.setattr(service.modeb_projection, "live", _live(set(refs)))
    traced = []
    original = service.state.read

    @contextmanager
    def read():
        with original() as db:
            db.set_trace_callback(traced.append)
            try:
                yield db
            finally:
                db.set_trace_callback(None)

    monkeypatch.setattr(service.state, "read", read)
    for options in ({}, {"scope": "mine", "audit": audit()}, {"state_filter": "active"}, {"provider": "codex"}):
        cursor = None
        while True:
            traced.clear()
            page = reads.tasks_page(service, cursor=cursor, **options)
            assert len(traced) <= 30
            assert sum("JOIN interaction i ON i.op=o.id" in sql for sql in traced) == 1
            assert not any("SELECT s.*,r.seq AS request_seq" in sql for sql in traced)
            baseline = [service.modeb_projection.status(row["task_id"]) for row in page["tasks"]]
            assert dumps(page["tasks"], sort_keys=True) == dumps(baseline, sort_keys=True)
            cursor = page["next_cursor"]
            if cursor is None:
                break


def test_wait_rechecks_remote_unobservable_lease_after_silent_owner_death(service, monkeypatch):
    ref = hold(service, "remote-killed", "kimi")
    lease_info = {"device": 1, "inode": 1, "token": "a" * 32}
    with service.state.write(task=ref) as tx:
        tx._db.execute("UPDATE task SET owner_id='remote-owner', head=json_set(head,'$.lease',json(?)) WHERE task_id=?",
                       (dumps(lease_info), ref.task_id))
    clock, seen = [0], []
    monkeypatch.setattr(service.modeb_projection, "live", lambda *_: None)
    monkeypatch.setattr(service.state, "active_lease_matches", lambda *_, **__: clock[0] < 4)
    monkeypatch.setattr(service, "clock", lambda: clock[0])

    def advance(version, remaining):
        clock[0] += 2

    original = service.modeb_projection.head

    def trace(*args, **kwargs):
        seen.append(clock[0])
        return original(*args, **kwargs)

    monkeypatch.setattr(service, "_await_change", advance)
    monkeypatch.setattr(service.modeb_projection, "head", trace)
    result = service.wait(None, task_id=ref.task_id, seconds=8)
    assert result["state"] == "unknown" and not result["wait_timed_out"]
    assert seen == [0, 2, 4]
