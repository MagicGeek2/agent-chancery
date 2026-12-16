"""Mode B Provider acceptance through TaskService and the original-read entry points."""

from contextlib import closing
from dataclasses import asdict, replace
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import time
from uuid import uuid4

import pytest

from chancery.common import ToolError
from chancery.native import encode
from chancery.permissions.modeb import CallbackCapture
from chancery.permissions.source import source_text
from chancery.state.modeb_projection import ModeBProjection, TurnProjection, turn_record
from chancery.state.modeb_store import (
    AdmissionKey, AuditCall, ModeBState, NativeBinding, Ref, ReserveRequest, Subscription, TerminalEvidence, UsageUnit,
)
from chancery.state.modeb_usage import ModeBUsage
from chancery.state.transcript import NativeSources, SourceRef, SummaryTranscript, acp_public
from chancery.tasks.modeb import ModeBTaskService as TaskService
from chancery.usage.ledger import Importer
from chancery.usage.source import Batch, Line, Unit
from peers.codex_frames import THREAD_ID, TURN_ID, agent_message_steps, completed_steps, history_steps, initialize_steps
from peers.codex_frames import frame, thread_steps, turn_steps
from peers.control import BINARIES


LONG_TEXT = ("字🧩abc\r\n" * 6500)[:41627]


@pytest.fixture
def state(tmp_path):
    with ModeBState.initialize(tmp_path / "mode-b") as state:
        file = state.root / "policy.toml"
        file.touch(mode=0o600)
        file.write_text('schema = 1\n')
        yield state


@pytest.fixture
def service(state, lab, monkeypatch):
    for key, value in lab.env.items():
        monkeypatch.setenv(key, value)
    settings = {f"{provider}_binary": str(path) for provider, path in BINARIES.items()}
    settings.update(codex_home=lab.env["CODEX_HOME"], native_rpc_timeout=3)
    with closing(TaskService(state, settings)) as service:
        yield service


def await_status(service, task_id, predicate, seconds=6):
    until = time.monotonic() + seconds
    while True:
        head = service.call("status", {"task_id": task_id})
        if predicate(head):
            return head
        if time.monotonic() >= until:
            pytest.fail(f"unexpected task state: {head}")
        time.sleep(.01)


def result_pages(service, task, turn, *, section="answer", limit=777, **extra):
    args = {"task_id": task, "turn_id": turn, "section": section, "limit": limit, **extra}
    offset, pages, digest = 0, [], None
    while True:
        page = service.call("result", {**args, "offset": offset, "snapshot_sha256": digest})
        pages.append(page["text"])
        digest = page["snapshot_sha256"]
        assert page["offset"] == offset
        if page["eof"]:
            break
        assert page["next_offset"] > offset
        offset = page["next_offset"]
    body = "".join(pages)
    assert len(body) == page["total_characters"]
    assert sha256(body.encode("utf-8")).hexdigest() == digest
    return body, page


def _open_acp(provider, session, *, followup=False, configure=True, model="fixture"):
    def option(name, current):
        return {"id": name, "currentValue": current, "options": [{"value": current}]}

    method = "session/new" if not followup else "session/load" if provider == "kimi" else "session/resume"
    options = [option("model", model)]
    if provider in ("kimi", "agy"):
        options.append(option("mode", "yolo" if provider == "kimi" else "default"))
    if provider == "agy":
        options.append(option("thought_level", "high"))
    config = {"sessionId": session, "configOptions": options}
    steps = [
        {"recv": {"method": "initialize"}, "capture_id": "init"},
        {"send": {"result": {"protocolVersion": 1, "agentCapabilities": {
            "loadSession": True, "sessionCapabilities": {"resume": {}},
        }}}, "reply_to": "init"},
        {"recv": {"method": method, **({"params": {"sessionId": session}} if followup else {})},
         "capture_id": "session"},
        {"send": {"result": config}, "reply_to": "session"},
    ]
    return steps + [
        {"respond_to": {"recv": {"method": "session/set_config_option"}, "send": {"result": config}}},
        {"recv": {"method": "session/prompt", "params": {"sessionId": session}}, "capture_id": "prompt"},
    ] if configure else steps


def _update(session, kind, **data):
    return {"method": "session/update", "params": {"sessionId": session, "update": {"sessionUpdate": kind, **data}}}


def _acp_answer(session, text, *, usage=None):
    result = {"stopReason": "end_turn"}
    if usage is not None:
        result["usage"] = usage
    return [
        {"send": _update(session, "agent_message_chunk", content={"type": "text", "text": text[:5]})},
        {"send": _update(session, "agent_message_chunk", content={"type": "text", "text": text[5:]})},
        {"send": {"result": result}, "reply_to": "prompt"},
    ]


def _open_codex(lab, *, rollout=None):
    opening = initialize_steps()
    opening[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    steps = thread_steps(lab.workspace)
    if rollout is not None:
        steps[1]["send"]["result"]["thread"]["path"] = str(rollout)
    return [*opening, *steps]


def _task(service, lab, provider, key=None):
    return service.call("dispatch", {"provider": provider, "workspace": str(lab.workspace),
                                     "instruction": "offline test prompt", "request_key": key or provider})


def test_four_provider_end_to_end_page_and_pinned_wait(state, service, lab):
    refs = {}
    for provider in ("kimi", "dsh", "agy"):
        session = provider + "-session"
        lab.peers.plan(provider, [
            *_open_acp(provider, session),
            *_acp_answer(session, f"{provider} 的结果 👋", usage={"totalTokens": 80} if provider == "agy" else None),
            {"gate": "keep-open"},
        ])
        refs[provider] = _task(service, lab, provider)
    steps = completed_steps(text="Codex 的结果 🔎")
    final = steps[-1]["send"]["params"]["turn"]["items"][0]
    lab.peers.plan("codex", [*_open_codex(lab), *turn_steps(),
                            *history_steps(lab.workspace, items={TURN_ID: [[final]]}), *steps,
                            {"gate": "keep-open"}])
    refs["codex"] = _task(service, lab, "codex")
    pinned = []
    for provider, receipt in refs.items():
        head = await_status(service, receipt["task_id"], lambda value: value["final"])
        pinned.append({key: head[key] for key in ("task_id", "operation_id", "turn_id")})
        assert result_pages(service, head["task_id"], head["turn_id"])[0].endswith("🔎" if provider == "codex" else "👋")
        transcript, _ = result_pages(service, head["task_id"], head["turn_id"], section="transcript")
        transcript = json.loads(transcript)
        assert transcript["entries"][-1]["kind"] == "final"
        assert set(transcript["entries"][-1]) == {"kind", "first_seq", "last_seq", "answer_ref"}
        usage = json.loads(service.call("result", {"task_id": head["task_id"], "section": "usage"})["text"])
        assert usage["state"] == ("settled" if provider == "agy" else "pending")
        assert usage["parts"] == ({"total_tokens": 80} if provider == "agy" else {})
    grouped = service.call("wait", {"tasks": pinned, "seconds": 0})
    assert [item["provider"] for item in grouped["completed"]] == list(refs)
    seen, cursor = [], None
    while True:
        page = service.call("tasks", {"limit": 1, "view": "summary", "cursor": cursor})
        seen.extend(item["provider"] for item in page["tasks"])
        cursor = page["next_cursor"]
        if cursor is None:
            break
        with pytest.raises(ToolError, match="another filter") as error:
            service.call("tasks", {"provider": "codex", "cursor": cursor})
        assert error.value.code == "invalid_cursor"
    assert seen == list(reversed(refs))
    assert service.call("tasks", {"state_filter": "active"})["tasks"] == []
    assert not list(state.store.rglob("*.bin"))


def test_agy_first_usage_uses_the_effective_native_model(state, service, lab):
    model = "gemini-4-neon"
    session = "agy-first-model"
    lab.peers.plan("agy", [
        *_open_acp("agy", session, model=model), *_acp_answer(session, "first result", usage={"totalTokens": 80}),
        {"gate": "open"},
    ])
    task = _task(service, lab, "agy")["task_id"]
    head = await_status(service, task, lambda row: row["final"])
    assert head["configuration"]["effective"]["model"]["value"] == model
    with state.read() as db:
        unit, = db.execute("SELECT model FROM usage_ledger WHERE kind='unit' AND source_kind='acp_prompt_usage'")
    assert unit["model"] == model
    result = service.call("result", {"task_id": task, "section": "usage"})
    usage = json.loads(result["text"])
    assert usage["units"][0]["model"] == model and usage["parts"]["total_tokens"] == 80


@pytest.mark.parametrize("readback", ["final", "retry", "unavailable", "disconnected"])
def test_codex_wait_and_host_completion_wait_for_answer_readback(state, service, lab, readback):
    terminal = frame("turn-completed")
    terminal["params"]["turn"].pop("items")
    terminal["params"]["turn"]["itemsView"] = "notLoaded"
    original = "从历史补读的完整终答 🧭\n第二行"
    item = agent_message_steps(text=original)[-1]["send"]["params"]["item"]
    data = [{"turnId": TURN_ID, "item": item}] if readback in ("final", "retry") else []
    reply = ([{"exit": 17}] if readback == "disconnected" else
             [{"send": {"result": {"data": data, "nextCursor": None}}, "reply_to": "items"}, {"gate": "open"}])
    if readback == "retry":
        reply[0]["reply_to"] = "retry"
        reply = [
            {"send": {"error": {"code": -32603, "message": "retry history read"}}, "reply_to": "items"},
            {"recv": {"method": "thread/items/list", "params": {"turnId": TURN_ID}}, "capture_id": "retry"},
            {"gate": "before-retry"}, *reply,
        ]
    lab.peers.plan("codex", [
        *_open_codex(lab), *turn_steps(), {"send": terminal},
        {"recv": {"method": "thread/items/list", "params": {"turnId": TURN_ID}}, "capture_id": "items"},
        {"gate": "before-readback"}, *reply,
    ])
    task = _task(service, lab, "codex")["task_id"]
    lab.peers.wait_gate("codex", "before-readback")
    head = service.call("status", {"task_id": task})
    assert head["prompt_terminal"] and head["answer_pending"] and not head["final"]
    ref = {key: head[key] for key in ("task_id", "operation_id", "turn_id")}
    bound = Ref(**ref, provider="codex")
    notices = state.notification_store
    with state.write(task=bound) as tx:
        tx.insert_call_audit(AuditCall("wait-origin", "host-conn", "dispatch", ref=bound))
        ticket = notices.subscribe(tx, Subscription(bound, "wait-origin", "host-conn",
                                                    "codex", "recipient", "session", session=THREAD_ID))
    grouped = service.call("wait", {"tasks": [ref], "seconds": .05})
    assert grouped["wait_timed_out"] and grouped["completed"] == []
    assert grouped["in_flight"][0]["turn_id"] == ref["turn_id"]
    single = service.call("wait", {"task_id": task, "seconds": .05})
    assert single["wait_timed_out"] and single["state"] == "running"
    assert state.admission_store.capacity().open == 1
    assert notices.list_pending(ticket=ticket) == ()

    lab.peers.release("codex", "before-readback")
    if readback == "retry":
        lab.peers.wait_gate("codex", "before-retry")
        single = service.call("wait", {"task_id": task, "seconds": .05})
        assert single["wait_timed_out"] and single["answer_pending"] and notices.list_pending(ticket=ticket) == ()
        lab.peers.release("codex", "before-retry")
    grouped = service.call("wait", {"tasks": [ref], "seconds": 5})
    assert not grouped["wait_timed_out"]
    (completed,) = grouped["completed"]
    assert not completed["in_flight"] and completed["state"] == "completed"
    assert state.admission_store.capacity().open == 0
    answer = service.call("result", {"task_id": task, "turn_id": ref["turn_id"], "section": "answer"})
    if readback in ("final", "retry"):
        assert completed["final"] and answer["final"] and answer["text"] == original
        assert answer["snapshot_sha256"] == sha256(original.encode()).hexdigest()
    else:
        reason = "native_final_answer_missing" if readback == "unavailable" else "native_connection_lost"
        assert not completed["final"] and not answer["final"] and answer["reason"] == reason
        assert completed["answer_attribution"]["reason"] == reason
    notice, = notices.list_pending(ticket=ticket)
    assert notice.event_key == "completed"


def test_recovery_settles_only_codex_answer_reads_without_a_live_owner(state, service):
    ref, native, lease, claim = _reserve_and_bind(state, provider="codex")
    with claim, lease:
        with state.write(task=ref) as tx:
            tx.record_terminal(ref, TerminalEvidence("completed", native, {"source": "codex"}),
                               defer_completion=True)
        service.start_recovery()
        assert state.admission_store.capacity().open == 1
        assert service.call("wait", {"task_id": ref.task_id, "seconds": 0})["answer_pending"]

    service.start_recovery()
    service.start_recovery()
    assert state.admission_store.capacity().open == 0
    head = service.call("wait", {"tasks": [asdict(ref)], "seconds": 0})
    original, = head["completed"]
    assert original["answer_attribution"]["reason"] == "owner_lease_unavailable"
    with state.read() as db:
        assert db.execute("SELECT count(*) FROM delivery WHERE event_key='completed'").fetchone()[0] == 1
    with state.write(task=ref) as tx:
        tx.publish_answer(ref, "later verified answer")
    head = service.call("status", {"task_id": ref.task_id})
    assert head["final"] and head["business_outcome"] == "succeeded"
    assert state.admission_store.capacity().open == 0


def test_codex_7200_deltas_write_only_at_barriers(state, service, lab, monkeypatch):
    assert len(LONG_TEXT) == 41627
    bits = [LONG_TEXT[index * len(LONG_TEXT) // 7200:(index + 1) * len(LONG_TEXT) // 7200] for index in range(7200)]
    start, sample, _, final = agent_message_steps(text=LONG_TEXT)
    prototype = sample["send"]
    deltas = [{"send": {**prototype, "params": {**prototype["params"], "delta": part}}} for part in bits]
    steps = completed_steps(text=LONG_TEXT)
    tool = {"type": "commandExecution", "id": "tool-1", "command": "printf fixture",
            "cwd": str(lab.workspace), "status": "completed", "commandActions": []}
    barrier = {"send": {"method": "item/completed", "params": {
        "threadId": THREAD_ID, "turnId": TURN_ID, "item": tool,
    }}}
    lab.peers.plan("codex", [
        *_open_codex(lab), *turn_steps(), {"gate": "before-deltas"},
        *history_steps(lab.workspace, items={TURN_ID: [[final["send"]["params"]["item"]]]}),
        start, *deltas, {"gate": "before-barrier"}, final, barrier, *steps[-2:], {"gate": "keep-open"},
    ])
    commits = []
    publish = state.changes.publish

    def counted_publish(*args, **kwargs):
        commits.append(time.monotonic())
        return publish(*args, **kwargs)

    monkeypatch.setattr(state.changes, "publish", counted_publish)
    task = _task(service, lab, "codex")["task_id"]
    lab.peers.wait_gate("codex", "before-deltas", timeout=6)
    await_status(service, task, lambda head: head["turn_id"] is not None)
    # The send receipt and native turn binding precede the baseline.
    controller = service.controller(task)
    until = time.monotonic() + 3
    while controller.original.native_turn_id is None and time.monotonic() < until:
        time.sleep(.005)
    assert controller.original.native_turn_id == TURN_ID
    with closing(sqlite3.connect(state.db_path, isolation_level=None)) as db:
        assert db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
    commits.clear()
    lab.peers.release("codex", "before-deltas")
    lab.peers.wait_gate("codex", "before-barrier", timeout=10)
    assert commits == []
    lab.peers.release("codex", "before-barrier")
    head = await_status(service, task, lambda row: row["final"], seconds=10)
    assert 2 <= len(commits) <= 4
    wal = state.db_path.with_name(state.db_path.name + "-wal")
    frames = (wal.stat().st_size - 32) // (4096 + 24)
    assert 0 < frames <= 40
    print(f"7200 Codex delta: {len(commits)} commits, {frames} WAL frames")
    body, page = result_pages(service, task, head["turn_id"])
    assert body == LONG_TEXT and page["final"]
    assert service.call("result", {"task_id": task, "turn_id": head["turn_id"],
                                   "offset": len(body), "snapshot_sha256": page["snapshot_sha256"]})["text"] == ""


def _reserve_and_bind(state, provider="kimi", *, suffix="one", task=None, lease=None, epoch=None, prompt_seq=1,
                      native_turn_id=None):
    key = AdmissionKey(provider, "followup" if task else "dispatch", suffix, sha256(suffix.encode()).hexdigest(), 2)
    op = state.admission_store.reserve(ReserveRequest(key, "workspace", "project", "prompt", task_id=task)).ref
    if lease is None:
        claim = state.leases.try_claim(op.task_id, "test-owner")
        lease = state.leases.try_acquire("task", op.task_id, claim=claim)
        with state.write(task=op) as tx:
            owner = tx.claim_owner(op.task_id, 0, lease=lease)
        epoch = owner.epoch
    else:
        claim = None
    session = str(uuid4()) if provider == "codex" else "native-session"
    native = NativeBinding("fixture-home", session, "native-conn", epoch, prompt_seq, native_turn_id or f"native-{suffix}")
    with state.write(task=op) as tx:
        ref = tx.bind_turn(op, native, {}, lease=lease)
    return ref, replace(native, turn_id=ref.turn_id), lease, claim


def _await_released(service, task):
    deadline = time.monotonic() + 5
    while service.controller(task) is not None:
        assert time.monotonic() < deadline, "Idle controller still owns its lease"
        time.sleep(.005)
    assert {item.name for item in (service.state.root / "locks").iterdir()} == {"maintenance.lock", "registry.lock"}


def test_dsh_followup_keeps_original_answer_and_records_close(service, lab):
    provider, session = "dsh", "dsh-session"
    lab.peers.plan(provider, [
        *_open_acp(provider, session), *_acp_answer(session, "first response"), {"gate": "first-open"},
    ])
    lab.peers.plan(provider, [
        *_open_acp(provider, session, followup=True), *_acp_answer(session, "second response"),
        {"gate": "second-open"},
    ], connection=2)
    lab.peers.plan(provider, [
        *_open_acp(provider, session, followup=True, configure=False),
        {"recv": {"method": "session/close", "params": {"sessionId": session}}, "capture_id": "close"},
        {"send": {"result": {"sessionId": session}}, "reply_to": "close"},
        {"gate": "close-open"},
    ], connection=3)
    task = _task(service, lab, provider)["task_id"]
    original = await_status(service, task, lambda row: row["final"])
    _await_released(service, task)
    answer = service.call("result", {"task_id": task, "turn_id": original["turn_id"]})
    follow = {"task_id": task, "instruction": "second", "request_key": "followup"}
    receipt = service.call("followup", follow)
    fresh = await_status(service, task, lambda row: row["final"] and row["operation_id"] == receipt["operation_id"])
    _await_released(service, task)
    assert fresh["turn_id"] != original["turn_id"]
    assert service.call("followup", follow)["replayed"]
    closed = service.call("close", {"task_id": task})
    assert closed["task_closed"] and closed["native_session_closed"] and closed["native_close"] == "closed"
    assert closed["replayed"] is False
    replay = service.call("close", {"task_id": task})
    assert replay["task_closed"] and replay["native_session_closed"] and replay["native_close"] == "closed"
    assert replay["replayed"] and replay["action_id"] == closed["action_id"]
    assert service.call("status", {"task_id": task})["task_closed"]
    _await_released(service, task)
    assert service.call("result", {"task_id": task, "turn_id": original["turn_id"],
                                   "snapshot_sha256": answer["snapshot_sha256"]})["text"] == "first response"


@pytest.mark.parametrize("provider", ["codex", "kimi", "agy"])
@pytest.mark.parametrize("close_running", [False, True])
def test_local_close_preserves_original_turn_and_capacity_evidence(state, service, lab, provider, close_running):
    (state.root / "policy.toml").write_text("schema = 1\n[delegation.concurrency]\nmax_open = 1\n")
    gate = [{"gate": "before-terminal"}] if close_running else []
    if provider == "codex":
        terminal = completed_steps(text="original answer")
        final = terminal[-1]["send"]["params"]["turn"]["items"][0]
        steps = [*_open_codex(lab), *turn_steps(), *history_steps(lab.workspace, items={TURN_ID: [[final]]}),
                 *gate, *terminal]
    else:
        session = f"{provider}-local-close"
        steps = [*_open_acp(provider, session), *gate, *_acp_answer(session, "original answer")]
    lab.peers.plan(provider, [*steps, {"gate": "idle"}])
    task = _task(service, lab, provider)["task_id"]
    if close_running:
        lab.peers.wait_gate(provider, "before-terminal")
    before = await_status(service, task, lambda row: row["write_status"] == "written" and
                          (row["in_flight"] if close_running else row["final"]))
    ref = Ref(task, before["operation_id"], before["turn_id"], provider)
    with state.write() as tx:
        tx.insert_call_audit(AuditCall("close-origin", "host-conn", "dispatch", ref=ref))
        ticket = state.notification_store.subscribe(tx, Subscription(
            ref, "close-origin", "host-conn", "kimi", "close-recipient", "ticket_only"))

    closed = service.call("close", {"task_id": task})
    assert closed["task_closed"] and closed["native_close"] == "unconfirmed"
    assert not closed["native_session_closed"] and not closed["replayed"]
    assert closed["in_flight"] is close_running and closed["prompt_terminal"] is not close_running
    assert service.call("close", {"task_id": task}) == {**closed, "replayed": True}
    head = service.call("status", {"task_id": task})
    assert head["task_closed"] and head["state"] == ("running" if close_running else "completed")
    with state.read() as db:
        assert db.execute("SELECT state FROM subscription WHERE ticket=?", (ticket,)).fetchone()[0] == "closed"
    assert not state.notification_store.list_pending(ticket=ticket)
    with pytest.raises(ToolError) as refused:
        service.call("followup", {"task_id": task, "instruction": "new prompt", "request_key": "after-close"})
    assert refused.value.code == "recovery_unavailable" and refused.value.body()["reason"] == "task_closed"
    if close_running:
        with pytest.raises(ToolError) as full:
            _task(service, lab, "dsh", "fresh")
        assert full.value.code == "capacity_reached"
        assert state.admission_store.capacity().open == 1
        lab.peers.release(provider, "before-terminal")

    settled = await_status(service, task, lambda row: row["final"] and not row["in_flight"])
    assert settled["task_closed"] and settled["native_close"] == "unconfirmed"
    result = service.call("result", {"task_id": task, "turn_id": settled["turn_id"]})
    assert result["task_closed"] and result["text"] == "original answer"
    assert state.admission_store.capacity().open == 0
    _await_released(service, task)
    assert not lab.peers.received(provider, method="session/close")
    assert not lab.peers.events(provider, connection=2)
    lab.peers.plan("dsh", [*_open_acp("dsh", "fresh"), *_acp_answer("fresh", "fresh answer")])
    fresh = _task(service, lab, "dsh", "fresh")
    assert await_status(service, fresh["task_id"], lambda row: row["final"])["state"] == "completed"


@pytest.mark.parametrize("provider", ["codex", "kimi", "agy"])
def test_local_close_releases_max_open_for_an_unarmed_admission(state, service, lab, provider):
    (state.root / "policy.toml").write_text("schema = 1\n[delegation.concurrency]\nmax_open = 1\n")
    key = AdmissionKey(provider, "dispatch", "unarmed", sha256(b"unarmed").hexdigest(), 2)
    ref = state.admission_store.reserve(ReserveRequest(key, str(lab.workspace), "project", "unarmed")).ref
    with pytest.raises(ToolError) as full:
        _task(service, lab, "dsh", "fresh")
    assert full.value.code == "capacity_reached"
    closed = service.call("close", {"task_id": ref.task_id})
    assert closed["task_closed"] and not closed["in_flight"] and closed["write_status"] == "not_written"
    head = service.call("status", {"task_id": ref.task_id})
    assert head["task_closed"] and not head["prompt_terminal"] and head["write_status"] == "not_written"
    assert not lab.peers.events(provider)
    lab.peers.plan("dsh", [*_open_acp("dsh", "after-unarmed"), *_acp_answer("after-unarmed", "fresh answer")])
    fresh = _task(service, lab, "dsh", "fresh")
    assert await_status(service, fresh["task_id"], lambda row: row["final"])["state"] == "completed"


def test_local_close_can_still_cancel_the_original_running_turn(state, service, lab):
    session = "local-close-cancel"
    lab.peers.plan("kimi", [
        *_open_acp("kimi", session), {"gate": "await-cancel"},
        {"recv": {"method": "session/cancel", "params": {"sessionId": session}}},
        {"send": {"result": {"stopReason": "cancelled"}}, "reply_to": "prompt"}, {"gate": "idle"},
    ])
    task = _task(service, lab, "kimi")["task_id"]
    lab.peers.wait_gate("kimi", "await-cancel")
    await_status(service, task, lambda row: row["write_status"] == "written")
    receipt = service.call("close", {"task_id": task})
    assert receipt["in_flight"] and receipt["task_closed"]
    lab.peers.release("kimi", "await-cancel")
    assert service.call("cancel", {"task_id": task})["write_status"] == "written"
    cancelled = await_status(service, task, lambda row: row["prompt_terminal"])
    assert cancelled["state"] == "cancelled" and cancelled["task_closed"]
    assert state.admission_store.capacity().open == 0


def test_dispatch_start_failure_releases_admission_for_replay(state, service, lab, monkeypatch):
    from chancery.tasks.modeb_controller import ModeBController

    def fail_start(_controller):
        raise RuntimeError("fixture thread start failure")

    with monkeypatch.context() as patch:
        patch.setattr(ModeBController, "start", fail_start)
        with pytest.raises(RuntimeError, match="start failure"):
            _task(service, lab, "kimi")
    replay = _task(service, lab, "kimi")
    assert replay["replayed"] and replay["state"] == "failed" and replay["write_status"] == "not_written"
    assert state.admission_store.capacity().open == 0
    _await_released(service, replay["task_id"])
    with state.read() as db:
        assert tuple(db.execute("SELECT phase,attempt FROM action WHERE kind='prompt'").fetchone()) == ("not_sent", 1)
        assert db.execute("SELECT basis FROM capacity").fetchone()[0] == "not_sent"
    lab.peers.plan("kimi", [*_open_acp("kimi", "retry-session"), *_acp_answer("retry-session", "fresh task")])
    fresh = _task(service, lab, "kimi", "fresh")
    assert await_status(service, fresh["task_id"], lambda row: row["final"])["state"] == "completed"


@pytest.mark.parametrize("tool", ["followup", "close"])
def test_refused_action_retires_the_provisional_controller(service, lab, monkeypatch, tool):
    session = "provisional-dsh"
    lab.peers.plan("dsh", [*_open_acp("dsh", session), *_acp_answer(session, "done"), {"gate": "idle"}])
    task = _task(service, lab, "dsh")["task_id"]
    await_status(service, task, lambda row: row["final"])
    _await_released(service, task)
    args = {"task_id": task}
    if tool == "followup":
        def refuse(*_args, **_kwargs):
            raise ToolError("capacity_reached", "fixture admission refused")

        monkeypatch.setattr(service, "_selection", refuse)
        args.update(instruction="second", request_key="refused")
    else:
        lab.peers.plan("dsh", [*_open_acp("dsh", session, followup=True, configure=False),
                                {"recv": {"method": "session/close"}, "capture_id": "close"},
                                {"send": {"result": {"sessionId": "different-session"}}, "reply_to": "close"},
                                {"gate": "refused-close"}], connection=2)
    with pytest.raises(ToolError) as refused:
        service.call(tool, args)
    assert refused.value.code == ("capacity_reached" if tool == "followup" else "binding_mismatch")
    _await_released(service, task)
    head = service.call("status", {"task_id": task})
    assert not head["native_session_closed"]
    # A transmitted close arms the local barrier independently of the
    # foreign reply. Refused followups must leave the local task open.
    assert head["task_closed"] is (tool == "close")
    if tool == "close":
        repeated = service.call("close", args)
        assert repeated["replayed"] and not repeated["native_session_closed"]
        assert len(lab.peers.received("dsh", connection=2, method="session/close")) == 1


def _acp_permission(session):
    tool = {"toolCallId": "tool-original", "title": "Read", "rawInput": {"path": "内容.md"}}
    update = _update(session, "tool_call", **tool)
    request = {"jsonrpc": "2.0", "id": "7", "method": "session/request_permission", "params": {
        "sessionId": session, "toolCall": tool, "options": [
            {"optionId": "allow", "kind": "allow_once"}, {"optionId": "deny", "kind": "reject_once"},
        ],
    }}
    raw = (json.dumps(request, ensure_ascii=False, separators=(", ", ": ")) + "\n").encode()
    return update, raw


def test_exact_native_permission_and_live_pause(state, service, lab):
    provider, session = "kimi", "kimi-session"
    update, raw = _acp_permission(session)
    reply = {"jsonrpc": "2.0", "id": "7", "result": {"outcome": {"outcome": "selected", "optionId": "allow"}}}
    lab.peers.plan(provider, [
        *_open_acp(provider, session), {"send": update}, {"raw": raw.decode()},
        {"recv": {key: value for key, value in reply.items() if key != "jsonrpc"}, "exact": True},
        *_acp_answer(session, "已收到原许可"), {"gate": "keep-open"},
    ])
    task = _task(service, lab, provider)["task_id"]
    head = await_status(service, task, lambda row: bool(row["pending_requests"]))
    assert head["state"] == "waiting_for_approval"
    assert state.admission_store.capacity().waiting == 1
    item, = head["pending_requests"]
    with state.read() as db:
        assert db.execute("SELECT event_key FROM delivery WHERE state='event'").fetchone()[0] == "needs_interaction"
    args = {"task_id": task, "request_id": item["request_id"]}
    with pytest.raises(ToolError) as absent:
        service.call("respond", {**args, "option_id": "allow", "review_sha256": item["review_sha256"]})
    assert absent.value.code == "permission_review_required"
    meta = service.call("result", args)
    original = service.call("result", {**args, "offset": 0})
    fixed = Path(meta["snapshot_ref"]["snapshot_file"]).read_bytes()
    assert fixed == original["text"].encode()
    assert sha256(fixed).hexdigest() == item["source_snapshot_sha256"]
    changed = service.call("respond", {**args, "option_id": "allow", "review_sha256": item["review_sha256"],
                                        "source_snapshot_sha256": item["source_snapshot_sha256"]})
    assert changed["write_status"] == "written"
    await_status(service, task, lambda row: row["final"])
    with state.read() as db:
        rows = {row["part"]: row["body"] for row in db.execute(
            "SELECT part,body FROM interaction WHERE request_id=? AND body IS NOT NULL", (item["request_id"],))}
        assert db.execute("SELECT state FROM interaction WHERE part='request'").fetchone()[0] == "resolved"
        assert not db.execute("SELECT 1 FROM delivery WHERE event_key='interaction_status'").fetchone()
    assert rows["request"] == raw
    assert rows["update"] == encode({"jsonrpc": "2.0", **update})
    assert rows["reply"] == encode(reply)
    assert state.admission_store.capacity().waiting == 0


@pytest.mark.parametrize("blocked_by", ["stale", "policy_changed"])
def test_acp_backpressure_rechecks_permission_and_policy_before_any_reply_byte(state, service, lab, monkeypatch, blocked_by):
    provider, session = "kimi", "backpressure-session"
    update, raw = _acp_permission(session)
    lab.peers.plan(provider, [*_open_acp(provider, session), {"send": update}, {"raw": raw.decode()},
                              {"gate": "pending-reply"}])
    task = _task(service, lab, provider)["task_id"]
    item, = await_status(service, task, lambda head: head["pending_requests"])["pending_requests"]
    controller = service.controller(task)
    native = controller.native
    process = native.transport._process
    writes, checks = [], []
    effective = service.check_effective

    def check(*args, **kwargs):
        checks.append(args)
        if len(checks) == 2 and blocked_by == "policy_changed":
            raise ToolError(blocked_by, "The effective policy changed while the native pipe was full")
        return effective(*args, **kwargs)

    class FullPipe:
        def __getattr__(self, name):
            return getattr(original, name)

        def write(self, data):
            writes.append(bytes(data))
            if len(writes) > 1:
                raise AssertionError("The previously authorized reply reached the native pipe again")
            update = (_update(session, "tool_call_update", toolCallId="tool-original", rawInput={"path": "新文件.md"})
                      if blocked_by == "stale" else _update(session, "plan", entries=[]))
            update = {"jsonrpc": "2.0", **update}
            native._receive(encode(update), update)
            raise BlockingIOError

    original = process.stdin
    with monkeypatch.context() as patch:
        patch.setattr(service, "check_effective", check)
        patch.setattr(process, "stdin", FullPipe())
        with pytest.raises(ToolError) as refused:
            service.call("respond", {"task_id": task, "request_id": item["request_id"], "option_id": "allow",
                                     "review_sha256": item["review_sha256"],
                                     "source_snapshot_sha256": item["source_snapshot_sha256"]})
    assert refused.value.code == blocked_by
    assert len(checks) == 2 and len(writes) == 1
    with state.read() as db:
        saved = db.execute("SELECT phase,receipt FROM action WHERE kind='reply'").fetchone()
        assert saved["phase"] == "not_sent"
        attempt, = json.loads(saved["receipt"])["attempts"]
        assert attempt["bytes_written"] == 0 and attempt["zero_effect"] is True
        if blocked_by == "stale":
            assert db.execute("SELECT count(*) FROM interaction WHERE part='update'").fetchone()[0] == 2


def test_late_acp_permission_overflow_releases_capacity_pause(state, service, lab, monkeypatch):
    from chancery.tasks import modeb_controller

    provider, session = "kimi", "overflow-session"
    update, raw = _acp_permission(session)
    revised = _update(session, "tool_call_update", toolCallId="tool-original", rawInput={"path": "新文件.md"})
    lab.peers.plan(provider, [*_open_acp(provider, session), {"send": update}, {"raw": raw.decode()},
                              {"gate": "late-update"}, {"send": revised}, {"gate": "open"}])
    task = _task(service, lab, provider)["task_id"]
    item, = await_status(service, task, lambda head: head["pending_requests"])["pending_requests"]
    assert state.admission_store.capacity().waiting == 1
    monkeypatch.setattr(modeb_controller, "RECEIVE_ITEMS", 2)
    lab.peers.release(provider, "late-update")
    head = await_status(service, task, lambda head: not head["pending_requests"])
    assert head["in_flight"] and state.admission_store.capacity().waiting == 0
    with state.read() as db:
        assert tuple(db.execute("SELECT state,pause,resume_reason FROM capacity").fetchone()) == (
            "held", None, "native_callback_scope_unavailable",
        )
        assert db.execute("SELECT state FROM interaction WHERE part='request'").fetchone()[0] == "unobservable"
        assert db.execute("""SELECT body FROM interaction WHERE request_id=? AND part='update'
                             ORDER BY seq DESC LIMIT 1""", (item["request_id"],)).fetchone()[0] == encode({"jsonrpc": "2.0", **revised})


def test_incomplete_permission_retains_original_but_refuses_reply(state):
    ref, native, lease, claim = _reserve_and_bind(state)
    with claim, lease:
        tool = {"toolCallId": "original", "title": "Read", "rawInput": {"path": "x"}}
        frame = {"jsonrpc": "2.0", "id": 7, "method": "session/request_permission", "params": {
            "sessionId": native.session_id, "toolCall": tool, "options": [{"optionId": "yes", "kind": "allow_once"}],
        }}
        capture = CallbackCapture(ref, native, 8, encode(frame), frame, "workspace", evidence_complete=False)
        with state.write(task=ref) as tx:
            review = capture.record(tx)
        with pytest.raises(ToolError) as denied:
            capture.reply(review, option_id="yes", review_sha256=review.review_sha, source_snapshot_sha256=review.source_sha)
        assert denied.value.code == "permission_review_required"
        with state.read() as db:
            assert db.execute("SELECT body FROM interaction WHERE part='request'").fetchone()[0] == encode(frame)
            assert db.execute("SELECT count(*) FROM interaction WHERE part='reply'").fetchone()[0] == 0


def test_summary_bounded_order_and_revisions():
    summary = SummaryTranscript("turn")
    summary.add(1, acp_public({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "甲"}}))
    summary.add(2, acp_public({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "乙"}}))
    tool = {"kind": "tool", "tool_id": "same", "state": "in_progress", "title": "Command"}
    summary.add(3, tool)
    summary.add(4, tool)
    summary.add(5, acp_public({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "丙"}}))
    summary.add(6, {"kind": "plan", "steps": [{"step": "read", "status": "pending"}]})
    summary.add(7, {"kind": "plan", "steps": [{"step": "read", "status": "completed"}]})
    summary.add(8, {"kind": "permission", "request_id": "original", "sha256": "a" * 64})
    for i in range(9, 99):
        summary.add(i, {"kind": "tool", "tool_id": str(i), "state": "completed", "title": "工具" * 50})
    value = summary.snapshot()
    assert len(value["entries"]) <= 64
    assert len(source_text(value).encode()) <= 16 * 1024
    assert [(e["kind"], e["first_seq"], e["last_seq"]) for e in value["entries"][:5]] == [
        ("message", 1, 2), ("tool", 3, 4), ("message", 5, 5), ("plan", 6, 7), ("permission", 8, 8),
    ]
    assert value["entries"][0]["excerpt"] == "甲乙"
    assert value["entries"][-1]["last_seq"] == 98
    assert value["omitted"]["count"] == 95 - len(value["entries"])
    assert (value["omitted"]["first_seq"], value["omitted"]["last_seq"]) == (
        12, value["entries"][8]["first_seq"] - 1,
    )


def test_native_range_rejections_and_late_final(state, tmp_path):
    ref, native, lease, claim = _reserve_and_bind(state)
    sources = NativeSources()
    source_root = tmp_path / "provider"
    source_root.mkdir()
    sources.register("kimi", "native", source_root)
    projection = ModeBProjection(state, native_sources=sources)
    with claim, lease:
        turn = TurnProjection(state, ref, native)
        turn.receive(1, {"kind": "message", "role": "commentary", "text": "progress"})
        turn.barrier(phase="completed", terminal=TerminalEvidence("completed", native, {"source": "fixture"}),
                     answer="part", answer_reason="answer_pending")
        args = {"task_id": ref.task_id, "turn_id": ref.turn_id, "section": "transcript", "transcript_view": "native"}
        with pytest.raises(ToolError) as none:
            projection.result(**args)
        assert none.value.details["reason"] == "no_native_source"
        partial = projection.result(ref.task_id, turn_id=ref.turn_id)
        turn.receive(2)
        turn.barrier(answer=LONG_TEXT, final=True)
        with pytest.raises(ToolError) as stale:
            projection.result(ref.task_id, turn_id=ref.turn_id, snapshot_sha256=partial["snapshot_sha256"])
        assert stale.value.code == "snapshot_changed"

        public = _update(native.session_id, "agent_message_chunk", content={"type": "text", "text": "实际原文 🌱"})
        public["params"]["turnId"] = native.native_turn_id
        private = _update(native.session_id, "agent_thought_chunk", content={"type": "text", "text": "private"})
        private["params"]["turnId"] = native.native_turn_id
        other = _update(native.session_id, "agent_message_chunk", content={"type": "text", "text": "other turn"})
        other["params"]["turnId"] = "wrong-turn"
        raw = encode(public) + encode(private) + encode(other)
        path = source_root / "trace.jsonl"
        path.write_bytes(b"prefix" + raw + b"unrelated tail")
        source = SourceRef("kimi", "native", path.name, native.session_id, native.connection_id, 1, ref.turn_id,
                           6, len(raw), sha256(raw).hexdigest(), "jsonl", 1, 2)
        wrong = replace(source, byte_offset=6 + len(encode(public)) + len(encode(private)),
                        byte_length=len(encode(other)), range_sha256=sha256(encode(other)).hexdigest())
        missing = replace(source, relative_path="missing.jsonl")
        short = replace(source, relative_path="short.jsonl")
        denied = replace(source, relative_path="link.jsonl")
        corrupted = replace(source, range_sha256="0" * 64)
        (source_root / "short.jsonl").write_bytes(b"broken")
        (source_root / "link.jsonl").symlink_to(path)
        for item in (source, wrong, missing, short, denied, corrupted):
            turn.summary.set_source(item)
        turn.barrier()
        summary_args = {**args, "transcript_view": "summary"}
        saved = projection.result(**summary_args)
        assert json.loads(saved["text"]) == turn.summary.snapshot()
        with state.read() as db:
            row = turn_record(db, ref)
            assert json.loads(row["binding"])["v"] == 2
            assert ref.turn_id not in row["transcript"] and "through_seq" not in row["transcript"]
            assert "omitted" not in row["transcript"] and LONG_TEXT[:160] not in row["transcript"]
        with state.write() as tx:
            tx._db.execute("UPDATE turn SET transcript=? WHERE turn_id=?",
                           (json.dumps(turn.summary.snapshot()), ref.turn_id))
        assert projection.result(**summary_args) == saved

    read = projection.result(**args, source_ref=asdict(source))
    assert [entry["text"] for entry in json.loads(read["text"])["entries"]] == ["实际原文 🌱"]
    assert read["range_sha256"] == source.range_sha256 and read["range_sha256"] != read["snapshot_sha256"]
    with path.open("ab") as stream:
        stream.write(b"another tail")
    assert projection.result(**args, source_ref=asdict(source))["snapshot_sha256"] == read["snapshot_sha256"]
    for pointer, reason in [(wrong, "binding_mismatch"), (missing, "missing"), (short, "short_read"),
                            (denied, "access_denied"), (corrupted, "digest_mismatch"),
                            (replace(source, relative_path="not-returned.jsonl"), "binding_mismatch")]:
        with pytest.raises(ToolError) as unavailable:
            projection.result(**args, source_ref=asdict(pointer))
        assert unavailable.value.code == "source_unavailable"
        assert unavailable.value.details["reason"] == reason
        assert unavailable.value.details["summary"]["turn_id"] == ref.turn_id
    sources.expire(source)
    with pytest.raises(ToolError) as expired:
        projection.result(**args, source_ref=asdict(source))
    assert expired.value.details["reason"] == "expired"
    assert projection.result(ref.task_id, turn_id=ref.turn_id)["final"]


def test_usage_ledger_cumulative_conflict_replacement_and_caller_scope(state):
    from chancery.usage.pricing import Pricing
    from chancery.usage.report import ledger_report

    ref, native, lease, claim = _reserve_and_bind(state)
    usage = ModeBUsage(state)
    with claim, lease:
        first = UsageUnit("thread", "first", "unit", "native", "settled", 1, {"total": 80},
                          ref=ref, cumulative_key="session")
        assert usage.apply(first).contribution == {"total": 80}
        assert usage.apply(first).contribution == {"total": 0}
        later = replace(first, unit_key="next", counts={"total": 105})
        assert usage.apply(later).contribution == {"total": 25}
        assert usage.apply(replace(later, revision=2)).contribution == {"total": 0}
        assert usage.turn(ref)["parts"] == {"total": 105}
        assert usage.apply(replace(later, unit_key="regressed", counts={"total": 85})).state == "conflict"
        assert usage.apply(replace(later, unit_key="other", source_kind="other")).state == "conflict"
        direct = UsageUnit("direct", "original", "unit", "native", "partial", 1, {"output": 5}, ref=ref)
        usage.apply(direct)
        usage.apply(replace(direct, state="settled", revision=2, counts={"output": 8}))
        report = usage.turn(ref)
        assert report["state"] == "conflict"
        assert report["parts"] == {"total": 105, "output": 8}

    line = Line(1, 0, b'{"fixture":true}\n', {"fixture": True})
    unit = Unit(("original",), "fixture", None, "native", {"input": 3}, {"input": 3, "total": 3}, "counted", (line,))
    batch = Batch("claude-jsonl", ("caller-session",), "fixture.jsonl", line.raw, [unit], len(line.raw))
    importer = Importer(state)
    importer.capture(batch.kind, batch.scope, lambda: batch, caller_selection={"phase": "caller"})
    scopes = usage.scopes(provider="claude-code")
    assert len(scopes) == 1
    assert scopes[0]["basis"]["selected"]
    report = ledger_report(state, Pricing(), {"provider": "claude-code"})
    assert report["totals"]["total_tokens"] == 3
    assert report["records"][0]["task_id"] is None
    with state.read() as db:
        assert db.execute("SELECT count(*) FROM usage_ledger WHERE kind='scope' AND op IS NULL").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM sqlite_schema WHERE type='table'").fetchone()[0] == 12
    assert not (state.store / "usage").exists()


def test_usage_conflict_survives_newer_revisions_in_and_after_one_barrier(state):
    ref, native, lease, claim = _reserve_and_bind(state, "codex")
    with claim, lease:
        turn = TurnProjection(state, ref, native)
        unit = UsageUnit(turn.usage_stream, ref.turn_id, "unit", "codex_token_usage", "settled", 1,
                         {"total": 100}, {"provider": "codex"}, ref=ref, cumulative_key="session")
        for revision, total in enumerate((100, 50, 120), 1):
            turn.observe_usage(replace(unit, revision=revision, counts={"total": total}))
        turn.barrier()
        with state.read() as db:
            saved = db.execute("SELECT state,revision,parts,basis FROM usage_ledger WHERE kind='unit'").fetchone()
            assert saved["state"] == "conflict" and json.loads(saved["basis"])["conflict"] == "cumulative_total_regressed"
            assert json.loads(saved["basis"])["counts"] == {"total": 50}
            assert json.loads(db.execute("SELECT parts FROM usage_ledger WHERE kind='frontier'").fetchone()[0]) == {
                "total": 100,
            }
        assert ModeBUsage(state).apply(replace(unit, revision=4, counts={"total": 150})).state == "conflict"
        assert ModeBUsage(state).turn(ref)["units"][0]["basis"]["conflict"] == "cumulative_total_regressed"


def test_codex_usage_keeps_observed_model_and_time_without_terminal_scan(state, service, lab):
    from chancery.usage.modeb import ledger_entries

    counts = {"totalTokens": 100, "inputTokens": 80, "outputTokens": 20,
              "cachedInputTokens": 17, "reasoningOutputTokens": 4}
    usage = {"method": "thread/tokenUsage/updated", "params": {
        "threadId": THREAD_ID, "turnId": TURN_ID,
        "tokenUsage": {"total": counts, "last": counts, "modelContextWindow": 475000},
    }}
    tool = {"method": "item/completed", "params": {"threadId": THREAD_ID, "turnId": TURN_ID, "item": {
        "type": "commandExecution", "id": "usage-barrier", "command": "printf fixture",
        "cwd": str(lab.workspace), "status": "completed", "commandActions": [],
    }}}
    steps = completed_steps(text="Metered result")
    final = steps[-1]["send"]["params"]["turn"]["items"][0]
    lab.peers.plan("codex", [*_open_codex(lab), *turn_steps(),
                            *history_steps(lab.workspace, items={TURN_ID: [[final]]}),
                            {"send": usage}, {"send": tool}, {"gate": "metered"},
                            *steps, {"gate": "open"}])
    task = _task(service, lab, "codex")["task_id"]
    deadline = time.monotonic() + 4
    while True:
        with state.read() as db:
            unit = db.execute("SELECT model,native_us,parts,basis FROM usage_ledger WHERE kind='unit'").fetchone()
        if unit is not None:
            break
        assert time.monotonic() < deadline
        time.sleep(.01)
    head = service.call("status", {"task_id": task})
    confirmed = head["configuration"]["effective"]["model"]
    assert not head["prompt_terminal"] and unit["model"] == confirmed["value"] and unit["native_us"] > 0
    packed = json.loads(unit["basis"])
    assert not {"counts", "turn_id"} & packed.keys() and "provider" not in packed["evidence"]
    report = ModeBUsage(state).turn(Ref(task, head["operation_id"], head["turn_id"], "codex"))
    basis = report["units"][0]["basis"]
    assert basis["evidence"]["provider"] == "codex" and basis["turn_id"] == head["turn_id"]
    assert basis["counts"] == json.loads(unit["parts"])
    lab.peers.release("codex", "metered")
    await_status(service, task, lambda row: row["final"])

    class Pricing:
        def price(self, provider, model, at, parts, dimensions, *, time_basis, issues):
            assert provider == "codex" and model == confirmed["value"] and at and parts["total_tokens"] == 100
            return time_basis

    with state.read() as db:
        assert not db.execute("SELECT 1 FROM usage_ledger WHERE kind='scan'").fetchone()
        records, pending, _, _ = ledger_entries(db, {"task_id": task}, Pricing())
        assert not pending and records[0]["pricing"] == "codex_event_observed"
    with state.write() as tx:
        tx._db.execute("UPDATE usage_ledger SET model=NULL,native_us=NULL WHERE kind='unit'")
    with state.read() as db:
        records, _, _, _ = ledger_entries(db, {"task_id": task}, Pricing())
        assert records[0]["pricing"] == "codex_config_observed"


def test_live_preview_coalesces_and_restart_reads_durable_frontier(state):
    ref, native, lease, claim = _reserve_and_bind(state)
    clock, changes = [0], []
    with claim, lease:
        turn = TurnProjection(state, ref, native, clock=lambda: clock[0], changed=lambda: changes.append(clock[0]))
        reader = ModeBProjection(state, live=lambda _: turn.live())
        other = ModeBProjection(state)
        first = {"kind": "tool", "tool_id": "scan", "title": "Tool", "state": "in_progress"}
        turn.receive(1, first)
        head = reader.status(ref.task_id)
        assert head["progress"]["source"] == "live"
        assert head["progress"]["last_durable_seq"] == 0
        clock[0] = 29
        turn.receive(2, {"kind": "message", "role": "commentary", "text": "more"})
        assert reader.status(ref.task_id)["revision"] == head["revision"]
        assert other.status(ref.task_id)["progress"]["source"] == "durable"
        clock[0] = 30
        turn.publish_live()
        assert changes == [0, 30]
        assert reader.status(ref.task_id)["progress"]["preview"] == "more"
        clock[0] = 61
        turn.receive(3, {"kind": "message", "role": "commentary", "text": "more"})
        assert changes == [0, 30]
        turn.barrier(phase="running")
        progress = other.status(ref.task_id)["progress"]
        assert progress["source"] == "durable" and progress["last_durable_seq"] == 3
    progress = ModeBProjection(state).status(ref.task_id)["progress"]
    assert progress["phase"] == "interrupted"
    assert progress["through_seq"] == 3
    assert state.admission_store.capacity().open == 1


@pytest.mark.parametrize(("provider", "kind", "total"), [
    ("kimi", "kimi-wire", 26045), ("dsh", "dsh-v4", 5621),
])
def test_acp_collects_original_log_in_mode_b(state, service, lab, provider, kind, total):
    from chancery.agents.routes import kimi_home
    from chancery.usage.collector import Collector

    fixtures = Path(__file__).resolve().parents[1] / "fixtures" / "usage"
    if provider == "kimi":
        session = "kimi-collected"
        home = Path(kimi_home(str(lab.workspace), lab.env))
        folder = home / "sessions" / ("wd_fixture_" + sha256(str(lab.workspace).encode()).hexdigest()[:12]) / session
        wire = folder / "agents" / "main" / "wire.jsonl"
        wire.parent.mkdir(parents=True)
        (folder / "state.json").write_bytes(encode({"id": session}))
        raw = (fixtures / "kimi-new.wire.jsonl").read_bytes()
    else:
        raw = (fixtures / "dsh-new.session.v4.jsonl").read_bytes()
        session = json.loads(raw.splitlines()[0])["id"]
        project = "-" + str(lab.workspace).replace("/", "-") + "--"
        wire = Path(lab.env["DSH_HOME"]) / "sessions" / project / session / "session.v4.jsonl"
        wire.parent.mkdir(parents=True)
        raw = raw.replace(b"<WORKSPACE>", str(lab.workspace).encode())
    raw = raw.replace(b"Fixture usage round one.", b"offline test prompt")
    wire.write_bytes(raw)
    lab.peers.plan(provider, [*_open_acp(provider, session), *_acp_answer(session, "bound result"), {"gate": "open"}])
    receipt = _task(service, lab, provider)
    task = receipt["task_id"]
    head = await_status(service, task, lambda row: row["final"])
    usage = service.call("result", {"task_id": task, "section": "usage"})
    assert json.loads(usage["text"])["state"] == "pending"
    # Retirement publishes its own task revision. A single scan needs a
    # stable revision (the stale-scan retry has a separate collector test).
    _await_released(service, task)
    Collector(state, service.usage_wake, service.stopped).scan_once()
    usage = json.loads(service.call("result", {"task_id": task, "section": "usage"})["text"])
    assert usage["state"] == "settled" and usage["parts"]["total_tokens"] == total
    summary = json.loads(service.call("result", {"task_id": task, "section": "transcript"})["text"])
    pointer, = summary["source_refs"]
    assert pointer["encoding"] == kind
    body, _ = result_pages(service, task, head["turn_id"], section="transcript", transcript_view="native",
                           source_ref=pointer)
    assert [entry["state"] for entry in json.loads(body)["entries"]] == ["started", "ended"]
    assert not (state.store / "usage").exists()


@pytest.fixture
def zstd_binary():
    path = shutil.which("zstd")
    assert path is not None
    return Path(path)


@pytest.mark.parametrize("suffix", ["zstd", "zst"])
def test_dsh_compressed_log_settles_usage_and_verifies_native_range(state, zstd_binary, service, lab, monkeypatch, suffix):
    from types import SimpleNamespace

    from chancery.state.archive import modeb_external_status, native_reference
    from chancery.usage import modeb
    from chancery.usage.collector import Collector

    monkeypatch.setenv("PATH", str(zstd_binary.parent), prepend=os.pathsep)

    def compress(data):
        return subprocess.run([zstd_binary, "-qc"], input=data, capture_output=True, timeout=5, check=True).stdout

    fixture = Path(__file__).resolve().parents[1] / "fixtures/usage/dsh-new.session.v4.jsonl"
    rows = [json.loads(line) for line in fixture.read_bytes().splitlines()]
    session = rows[0]["id"]
    workspace = str(lab.workspace)
    rows[0]["cwd"] = workspace
    for row in rows:
        if row["type"] == "user/message" and row["data"]["source"]["kind"] == "user":
            row["data"]["content"][0]["text"] = "offline test prompt"
        if row["type"] == "assistant/message":
            row["data"]["message"]["content"] = [{"type": "text", "text": "DSH 原生答复 🧭"}]
    raw = b"".join(map(encode, rows))
    project = "-" + workspace.replace("/", "-") + "--"
    wire = Path(lab.env["DSH_HOME"]) / "sessions" / project / session / f"session.v4.jsonl.{suffix}"
    wire.parent.mkdir(parents=True)
    wire.write_bytes(compress(raw))
    lab.peers.plan("dsh", [*_open_acp("dsh", session), *_acp_answer(session, "ACP result"), {"gate": "open"}])
    task = _task(service, lab, "dsh")["task_id"]
    head = await_status(service, task, lambda row: row["final"] and service.controller(task) is None)
    usage_args = {"task_id": task, "turn_id": head["turn_id"], "section": "usage"}
    collector = Collector(state, service.usage_wake, service.stopped)
    scanner_now = time.time_ns() + 60_000_000_000
    monkeypatch.setattr(modeb, "time", SimpleNamespace(time_ns=lambda: scanner_now))
    with monkeypatch.context() as unavailable:
        unavailable.setenv("PATH", str(lab.directory / "no-commands"))
        unavailable.setattr(modeb, "_RETRY_US", 0)
        collector.scan_once()
    usage = json.loads(service.call("result", usage_args)["text"])
    scan, = usage["scans"]
    assert scan["state"] == "pending" and scan["basis"]["evidence"]["reason"] == "unknown_missing_zstd"

    collector.scan_once()
    usage = json.loads(service.call("result", usage_args)["text"])
    assert usage["state"] == "settled" and usage["parts"]["total_tokens"] == 5621
    assert usage["units"][0]["basis"]["evidence"]["source_ref"]["ranges"]
    args = {**usage_args, "section": "transcript"}
    summary, _ = result_pages(service, task, head["turn_id"], section="transcript")
    pointer, = json.loads(summary)["source_refs"]
    assert pointer["encoding"] == "dsh-v4" and pointer["relative_path"].endswith(wire.name)
    start = pointer["byte_offset"]
    end = start + pointer["byte_length"]
    assert pointer["range_sha256"] == sha256(raw[start:end]).hexdigest()
    native_args = {**args, "transcript_view": "native", "source_ref": pointer}
    with wire.open("ab") as stream:
        stream.write(compress(encode({"type": "permission/preset", "seq": 19, "data": {}})))
    native = service.call("result", native_args)
    assert native["range_sha256"] == pointer["range_sha256"]
    assert json.loads(native["text"])["entries"] == [
        {"kind": "turn", "state": "started"},
        {"kind": "message", "role": "assistant", "text": "DSH 原生答复 🧭"},
        {"kind": "turn", "state": "ended"},
    ]
    refs = [native_reference(pointer)]
    roots = {pointer["root_alias"]: lab.env["DSH_HOME"]}
    assert modeb_external_status(refs, roots)["status"] == "verified"
    with monkeypatch.context() as unavailable:
        unavailable.setenv("PATH", str(lab.directory / "no-commands"))
        with pytest.raises(ToolError) as missing_decoder:
            service.call("result", native_args)
    assert missing_decoder.value.details["reason"] == "unknown_missing_zstd"
    wire.write_bytes(compress(raw.replace("DSH 原生答复".encode(), "DSH 原件变更".encode())))
    with pytest.raises(ToolError) as modified:
        service.call("result", native_args)
    assert modified.value.details["reason"] == "digest_mismatch"
    wire.rename(wire.with_name("moved-log"))
    with pytest.raises(ToolError) as missing:
        service.call("result", native_args)
    assert missing.value.code == "source_unavailable" and missing.value.details["reason"] == "missing"
    assert modeb_external_status(refs, roots)["references"][0]["availability"] == "missing"
    assert service.call("result", args)["text"] == summary
    assert json.loads(service.call("result", usage_args)["text"])["parts"]["total_tokens"] == 5621


def test_dsh_ledger_reports_readable_usage_while_the_turn_is_open(state, service, lab):
    from chancery.usage.collector import Collector

    fixture = Path(__file__).resolve().parents[1] / "fixtures/usage/dsh-new.session.v4.jsonl"
    records = [json.loads(line) for line in fixture.read_bytes().splitlines()]
    session = records[0]["id"]
    workspace = str(lab.workspace)
    records[0]["cwd"] = workspace
    request = next(row for row in records if row["type"] == "user/message" and row["data"]["source"]["kind"] == "user")
    request["data"]["content"][0]["text"] = "offline test prompt"
    project = "-" + workspace.replace("/", "-") + "--"
    wire = Path(lab.env["DSH_HOME"]) / "sessions" / project / session / "session.v4.jsonl"
    wire.parent.mkdir(parents=True)
    wire.write_bytes(b"".join(encode(row) for row in records if row["type"] != "turn/end"))
    start_prompt, *rest = _acp_answer(session, "ACP result")
    lab.peers.plan("dsh", [*_open_acp("dsh", session), start_prompt, {"gate": "before-terminal"}, *rest])
    task = _task(service, lab, "dsh")["task_id"]
    lab.peers.wait_gate("dsh", "before-terminal")
    head = await_status(service, task, lambda row: row["write_status"] == "written")
    collector = Collector(state, service.usage_wake, service.stopped)
    collector.scan_once()
    running = service.call("status", {"task_id": task})
    assert running["turn_id"] == head["turn_id"] and running["prompt_terminal"] is False
    assert running["final"] is False and running["business_outcome"] != "succeeded"

    def report_record():
        result = lab.cli("usage", "report", "--state-dir", state.root, "--task-id", task)
        assert result.returncode == 0, result.stderr
        report = json.loads(result.stdout)
        [record] = report["records"]
        assert record["turn_id"] == head["turn_id"] and record["native_format_version"] == 4
        assert record["total_tokens"] == report["totals"]["total_tokens"] == 5621
        return record

    observed = report_record()
    assert observed["state"] == "observed"
    wire.write_bytes(b"".join(map(encode, records)))
    lab.peers.release("dsh", "before-terminal")
    await_status(service, task, lambda row: row["prompt_terminal"] is True)
    collector.scan_once()
    settled = report_record()
    assert settled["state"] == "settled" and settled["native_unit_key"] == observed["native_unit_key"]


def test_codex_rollout_fixed_range_and_original_answer_after_terminal(state, service, lab):
    home = Path(lab.env["CODEX_HOME"])
    rollout = home / "sessions" / "2026" / "12" / "01" / f"rollout-2026-12-01T01-02-03-{THREAD_ID}.jsonl"
    rollout.parent.mkdir(parents=True)
    header = encode({"type": "session_meta", "payload": {"id": THREAD_ID}})
    first = encode({"type": "turn_context", "payload": {"turn_id": TURN_ID}})
    first += encode({"type": "event_msg", "payload": {"type": "agent_message", "phase": "commentary",
                                                       "message": "核对真实范围"}})
    rollout.write_bytes(header + first)
    original = "晚到的公开终答 🧭"
    item = agent_message_steps(text=original)[-1]["send"]["params"]["item"]
    terminal = frame("turn-completed")
    terminal["params"]["turn"].update(items=[], itemsView="notLoaded")
    parent_link = home.parent / "codex-home-parent"
    parent_link.symlink_to(home.parent, target_is_directory=True)
    opening = _open_codex(lab, rollout=rollout)
    opening[1]["send"]["result"]["codexHome"] = str(parent_link / home.name)
    lab.peers.plan("codex", [
        *opening, *turn_steps(),
        {"send": frame("thread-idle")}, {"send": terminal},
        {"recv": {"method": "thread/items/list", "params": {"turnId": TURN_ID}}, "capture_id": "items"},
        {"gate": "late"},
        {"send": {"result": {"data": [{"turnId": TURN_ID, "item": item}], "nextCursor": None}}, "reply_to": "items"},
        {"gate": "open"},
    ])
    task = _task(service, lab, "codex")["task_id"]
    lab.peers.wait_gate("codex", "late", timeout=5)
    head = await_status(service, task, lambda row: row["prompt_terminal"])
    turn = head["turn_id"]
    assert not head["final"]
    summary = json.loads(service.call("result", {"task_id": task, "turn_id": turn, "section": "transcript"})["text"])
    pointer, = summary["source_refs"]
    assert pointer["byte_offset"] == len(header) and pointer["range_sha256"] == sha256(first).hexdigest()
    with rollout.open("ab") as output:
        output.write(encode({"type": "event_msg", "payload": {
            "type": "agent_message", "phase": "final_answer", "message": original,
        }}))
    lab.peers.release("codex", "late")
    await_status(service, task, lambda row: row["final"])
    assert result_pages(service, task, turn)[0] == original
    native_args = {"task_id": task, "turn_id": turn, "section": "transcript",
                   "transcript_view": "native", "source_ref": pointer}
    with ModeBState.open(state.root) as fresh_state:
        with closing(TaskService(fresh_state, {"codex_home": str(home)})) as fresh:
            read = fresh.call("result", native_args)
    assert json.loads(read["text"])["entries"] == [{"kind": "message", "role": "commentary", "text": "核对真实范围"}]
    assert read["range_sha256"] == pointer["range_sha256"]


@pytest.mark.parametrize("version", ["2.0", "omitted", None, "1.0"])
def test_codex_reviews_original_request_with_optional_wire_version(state, service, lab, version):
    from peers.codex_frames import callback_step

    frame = callback_step("command-request", workspace=lab.workspace, rpc_id="permission")["send"]
    if version != "omitted":
        frame = {"jsonrpc": version, **frame}
    supported = version in ("2.0", "omitted")
    reply = {"id": "permission", "result": {"decision": "accept"}}
    raw = (json.dumps(frame, ensure_ascii=False, separators=(", ", ": ")) + "\n").encode()
    steps = [*_open_codex(lab), *turn_steps(), {"raw": raw.decode()}]
    if supported:
        steps.extend([{"recv": reply, "exact": True}, {"send": {"method": "serverRequest/resolved", "params": {
            "threadId": THREAD_ID, "requestId": "permission",
        }}}, {"gate": "resolved"}])
    lab.peers.plan("codex", [*steps, {"gate": "open"}])
    task = _task(service, lab, "codex")["task_id"]
    head = await_status(service, task, lambda row: bool(row["pending_requests"])
                        and not row.get("pending_requests_limitation"))
    request, = head["pending_requests"]
    args = {"task_id": task, "request_id": request["request_id"]}
    assert request["respondable"] is supported
    if supported:
        option = next(item["option_id"] for item in request["options"] if item["option_id"] == "accept")
        with pytest.raises(ToolError) as blocked:
            service.call("respond", {**args, "option_id": option, "review_sha256": "0" * 64,
                                     "source_snapshot_sha256": request["source_snapshot_sha256"]})
        assert blocked.value.code == "permission_review_required"
        service.call("respond", {**args, "option_id": option, "review_sha256": request["review_sha256"],
                                 "source_snapshot_sha256": request["source_snapshot_sha256"]})
        lab.peers.wait_gate("codex", "resolved")
        deadline = time.monotonic() + 4
        while True:
            with state.read() as db:
                if db.execute("SELECT state FROM interaction WHERE part='request'").fetchone()[0] == "resolved":
                    assert db.execute("SELECT pause FROM capacity").fetchone()[0] is None
                    assert not db.execute("SELECT 1 FROM delivery WHERE event_key='interaction_status'").fetchone()
                    break
            assert time.monotonic() < deadline
            time.sleep(.01)
    else:
        with pytest.raises(ToolError) as blocked:
            service.call("respond", {**args, "option_id": "cancel"})
        assert blocked.value.code == "permission_review_required"
    with state.read() as db:
        parts = {part: body for part, body in db.execute(
            "SELECT part,body FROM interaction WHERE body IS NOT NULL")}
    assert parts["request"] == raw
    if supported:
        assert parts["reply"] == encode(reply)
    else:
        assert "reply" not in parts


def test_lost_acp_wire_keeps_capacity_and_never_promotes_stream_text(state, service, lab):
    provider, session = "agy", "lost-session"
    tool = {"type": "tool_call", "toolCallId": "first", "title": "Read", "status": "completed"}
    lab.peers.plan(provider, [
        *_open_acp(provider, session),
        {"send": _update(session, tool.pop("type"), **tool)},
        {"send": _update(session, "agent_message_chunk", content={"type": "text", "text": "unfinished reply"})},
        {"close_stdout": True},
    ])
    task = _task(service, lab, provider)["task_id"]
    head = await_status(service, task, lambda row: row["state"] == "unknown")
    assert head["in_flight"] and head["observation_ended"] and not head["prompt_terminal"]
    assert state.admission_store.capacity().open == 1
    page = service.call("result", {"task_id": task, "turn_id": head["turn_id"]})
    assert not page["final"] and page["text"] == "unfinished reply"
    assert page["reason"] == "partial_native_reply"


@pytest.mark.parametrize("count,size", [(128, 8), (16, 512 * 1024)])
def test_mode_b_codex_transport_holds_receive_credit(tmp_path, count, size):
    from threading import Event, Thread
    from chancery.native.codex.connection import AppServer, Packet
    from chancery.native.modeb import CODEX_RECEIVE_BYTES, RECEIVE_ITEMS

    server = AppServer(["fixture"], str(tmp_path), {}, write_timeout=1,
                       receive_limits=(RECEIVE_ITEMS, CODEX_RECEIVE_BYTES))
    for _ in range(count):
        server._enqueue(Packet(message={"method": "fixture"}, size=size), complete=True)
    blocked = Event()

    def produce():
        server._enqueue(Packet(message={"method": "following"}, size=size), complete=True)
        blocked.set()

    worker = Thread(target=produce)
    worker.start()
    try:
        assert not blocked.wait(.02)
        first = server.receive(0)
        assert first.receive_seq == 1
        assert not blocked.wait(.02)
        server.finish_receive(first.receive_seq)
        assert blocked.wait(1)
        assert server._bytes <= CODEX_RECEIVE_BYTES
        assert len(server.unfinished_receive_sequences()) <= RECEIVE_ITEMS
    finally:
        server.stop_receiving()
        worker.join(1)


def test_acp_replay_at_identity_limit_does_not_leak_into_current_turn(service, tmp_path):
    from chancery.native.modeb import ACPConnection
    from chancery.tasks.modeb_controller import ModeBController

    state = service.state
    key = AdmissionKey("kimi", "dispatch", "replay", sha256(b"replay").hexdigest(), 2)
    ref = state.admission_store.reserve(ReserveRequest(key, str(tmp_path), "project", "prompt")).ref
    with state.leases.try_claim(ref.task_id, service.instance_id) as claim, state.leases.try_acquire(
            "task", ref.task_id, claim=claim) as lease:
        with state.write(task=ref) as tx:
            owner = tx.claim_owner(ref.task_id, 0, lease=lease)
        ctrl = ModeBController(service, ref, str(tmp_path), lease, claim, owner)
        ctrl.native = ACPConnection("kimi", str(tmp_path), service.settings, ctrl._acp_receive, ctrl.verify_owner)
        native = NativeBinding(ctrl.native.adapter.home_ref, "session", ctrl.connection, owner.epoch, 1, "native-turn")
        projection = ctrl._bind(ref, native, {})

        def incoming(seq, update, session="session"):
            frame = {"method": "session/update", "params": {"sessionId": session, "update": update}}
            ctrl._acp_receive(seq, encode(frame), frame)

        tool = {"sessionUpdate": "tool_call", "toolCallId": "old", "title": "read"}
        incoming(1, tool)
        incoming(2, {**tool, "toolCallId": "new"}, "another-session")
        chunk = {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "history"}}
        for i in range(1024):
            incoming(i + 3, {**chunk, "messageId": str(i)})
        incoming(1027, {**chunk, "messageId": "0"})
        with pytest.raises(ToolError, match="replay identity budget"):
            incoming(1028, {**chunk, "messageId": "overflow"})
        ctrl._acp_sent = True
        incoming(1029, {**chunk, "messageId": "0"})
        update = {**tool, "sessionUpdate": "tool_call_update", "status": "completed"}
        incoming(1030, update)
        assert "native_start_evidence" not in projection.progress
        assert ctrl._acp_answer.getvalue() == ""
        incoming(1031, {**update, "toolCallId": "new"})
        assert projection.progress["native_start_evidence"]["native_record_ref"]["sequence"] == 1031
