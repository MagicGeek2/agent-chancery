"""Exercise Mode B host contracts through MCP frames and the frozen Store."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from dataclasses import asdict, replace
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import select
import shlex
import subprocess
import sys
from threading import Event, Thread
from time import monotonic, monotonic_ns, sleep, time_ns
from uuid import uuid4

import pytest

from chancery.agents.probe import AgyProbes
from chancery.agents.routes import Route
from chancery.api.modeb_info import entry_key, inventory, program_key
from chancery.api.receipts import ReceiptOptions
from chancery.api.schema import TOOL_SCHEMAS, validate
from chancery.api.stdio import Server, _capacity_reply, _frame, _tool_body
from chancery.common import ToolError, decode_cursor, dumps, fingerprint
from chancery.hosts import CODEX_CEILING_BYTES, claude, codex, modeb_claude, modeb_codex
from chancery.hosts.codex_wire import host_context
from chancery.hosts.modeb import Broker, delivery_rows
from chancery.state.modeb_audit import AuditCall, COVERAGE, ModeBAuditLog, _verify_reads, needs_persistence, pending_waits
from chancery.state.modeb_schema import read_meta
from chancery.state.modeb_store import (
    AuditCall as StoreCall, ModeBError, ModeBState, NativeBinding, Ref, ReserveRequest, Subscription, TerminalEvidence,
)
from chancery.state.policy_file import INITIAL_POLICY_WITH_AGY, write_policy
from chancery.state.types import AdmissionKey
from chancery.tasks.modeb import ModeBTaskService


@pytest.fixture
def state(tmp_path):
    with ModeBState.initialize(tmp_path / "state", timeout=.12) as state:
        write_policy(state.root, INITIAL_POLICY_WITH_AGY)
        yield state


@pytest.fixture
def peer(state):
    with ModeBState.open(state.root) as second:
        yield second


def _reserve(state, name, *, audit=None):
    return state.admission_store.reserve(ReserveRequest(
        AdmissionKey("kimi", "dispatch", name, fingerprint(name), 1), "workspace", "project", name, audit=audit,
    )).ref


def _terminal(state, name, *, answer="短正文"):
    return _finish(state, _reserve(state, name), name, answer=answer)


def _finish(state, op, name, *, answer):
    with state.leases.try_acquire("task", op.task_id, owner_id="writer") as lease:
        with state.write() as tx:
            owner = tx.claim_owner(op.task_id, 0, lease=lease)
            session = str(uuid4()) if op.provider == "codex" else "session-" + name
            native = NativeBinding("profile", session, "native-connection", owner.epoch, 1, "turn-" + name)
            op = tx.bind_turn(op, native, {}, lease=lease)
            tx.record_terminal(op, TerminalEvidence("completed", native, {"reason": "completed"}),
                               outcome="succeeded")
            if answer is not None:
                tx.publish_answer(op, answer)
    return op


def _subscribe(state, op, thread, context, *, host="codex", connection="origin", channel="event_wake"):
    invocation = uuid4().hex
    identity = {"host": host}
    if thread:
        identity["host_session"] = thread
    if context:
        identity["host_context"] = context
    with state.write() as tx:
        tx.insert_call_audit(StoreCall(invocation, connection, "dispatch", ref=op, identity=identity))
        ticket = state.notification_store.subscribe(tx, Subscription(
            op, invocation, connection, host, uuid4().hex, "session" if thread else "origin_connection",
            thread, context, channel,
        ))
        tx.publish_call_audit(invocation, {"v": 1, "flushed": True, "bytes_written": 50, "frame_bytes": 50})
    return ticket


class _Tasks:
    """Exercise the MCP boundary with a substitute for package B's task service."""

    def __init__(self, state, ref):
        self.state, self.ref = state, ref

    def start_recovery(self):
        pass

    def stop_observing(self):
        pass

    def close(self):
        pass

    def admitted_reply(self, _call):
        return None

    def call(self, tool, args, call):
        if tool == "dispatch":
            receipt = self.state.admission_store.reserve(ReserveRequest(
                AdmissionKey(args["provider"], "dispatch", args["request_key"], fingerprint(args["instruction"]), 1),
                args["workspace"], "project", args["instruction"], audit=call.admission_audit(),
            ))
            identity = asdict(receipt.ref)
            return {**identity, "request_key": args["request_key"], "replayed": receipt.replayed,
                    "operation": identity}
        ref = self.ref
        if tool == "result" and args.get("section") == "transcript":
            return {**asdict(ref), **{key: args[key] for key in ("transcript_view", "source_ref") if key in args}}
        if tool == "result" and "request_id" not in args:
            page = asdict(self.state.read_answer_page(ref))
            page.pop("ref")
            return {**asdict(ref), **page, "source": "answer", "state": "completed"}
        if tool == "status":
            return {**asdict(ref), "prompt_terminal": True, "state": "completed", "final": True,
                    "terminal_kind": "completed", "stop_reason": "completed", "operation": asdict(ref)}
        with self.state.read() as db:
            if tool == "tasks":
                return {"tasks": [dict(row) for row in db.execute("SELECT task_id FROM task ORDER BY id")]}
            if tool == "wait":
                return {"pending": [asdict(ref)], "wait_timed_out": True}
            if tool == "result" or tool == "artifact":
                return {"text": "", "offset": 0, "eof": True, "snapshot_sha256": sha256(b"").hexdigest()}
        raise AssertionError(tool)


class _Source:
    def evidence(self):
        return {"source_set_sha256": "0" * 64, "untracked_loaded_modules": []}


class _Connection:
    def __init__(self, sink, reader):
        self.sink, self.reader = sink, reader
        self.request_id = 0

    def rpc(self, method, **params):
        self.request_id += 1
        self.sink.write(_frame(self.request_id, method=method, params=params))
        self.sink.flush()
        ready, _, _ = select.select([self.reader], [], [], 8)
        assert ready, f"Timed out waiting for {method}"
        wire = self.reader.readline()
        response = json.loads(wire)
        assert response["id"] == self.request_id
        return response, wire

    def call(self, tool, args=None, *, meta=None, error=False):
        response, wire = self.rpc("tools/call", name=tool, arguments=args or {}, _meta=meta or {})
        result = response["result"]
        assert result["isError"] is error, result
        return json.loads(result["content"][0]["text"]), wire


@contextmanager
def _mcp(state, ref, *, client="test", codex_enabled=False, options=None, settings=None):
    defined = {"codex_desktop_notify": codex_enabled, "claude_hook_wake": False,
               "agent_routes": {"kimi": Route("kimi", "fixture-home", "", None, "fixture")}}
    defined.update(settings or {})
    server = Server(state, _Tasks(state, ref), defined, _Source())
    input_fd, send_fd = os.pipe()
    receive_fd, output_fd = os.pipe()
    with os.fdopen(send_fd, "wb") as sink, os.fdopen(receive_fd, "rb") as reader:
        thread = Thread(target=server.run, args=(input_fd, output_fd), daemon=True)
        thread.start()
        try:
            client_io = _Connection(sink, reader)
            response, _ = client_io.rpc("initialize", clientInfo={"name": client}, **(options or {}))
            assert "result" in response, response
            yield client_io, server
        finally:
            sink.close()
            thread.join(8)
            os.close(input_fd)
            os.close(output_fd)
            assert not thread.is_alive()


def _cycle(measure):
    for index in range(1000):
        measure(index)


@pytest.mark.parametrize("fields", [{}, {"occupants": []}, {"limit_scope": "provider_execution", "occupants": []}])
def test_capacity_reply_accepts_missing_or_empty_occupants_for_oversize_id(fields):
    body = ToolError("capacity_reached", "No available slots", **fields).body()
    bounded, wire = _capacity_reply("x" * CODEX_CEILING_BYTES, body)
    assert bounded["occupants"] == []
    response = json.loads(wire)
    assert response["id"] is None and response["error"]["code"] == -32600
    assert len(wire) <= CODEX_CEILING_BYTES


def test_modeb_inventory_reads_shared_consent_and_entry_settings(state, tmp_path, monkeypatch):
    from chancery.agents import provider_bindings

    monkeypatch.setattr(
        provider_bindings,
        "probe_live_cc_switch",
        lambda *_args, **_kwargs: provider_bindings.CCSwitchSnapshot(
            status="ok",
            all_cards={
                "kimi": (
                    provider_bindings.LiveCCSwitchCard(
                        provider="kimi", app_type="kimi", card_fp="fp-private",
                        card_short_id="private-fixture", display_name="private-fixture",
                        category="official", provider_type="kimi_oauth",
                        cost_multiplier_hint=None, is_current=True, mode_hint="subscription",
                    ),
                ),
            },
        ),
    )
    executable = tmp_path / "program"
    executable.touch(mode=0o700)
    route = Route("kimi", "fixture-home", "", str(executable), "fixture")
    routes = {"kimi": route}
    observed = time_ns() // 1000
    consent_at = "2026-11-01T00:00:00Z"
    cards = {"value": [{"id": "private-fixture", "is_current": True}], "source": "cc_switch", "observed_at": consent_at}
    meta = {"v": 1, "observed_us": observed,
            "settings": {"cc_switch_consent": "yes", "consent_at": consent_at,
                         "managed_paths": {}, "cc_switch_versions": []}}
    fields = {"family": "kimi", "home": route.home, "role": "callee", "profile": route.profile,
              "alias": "Fixture alias", "note": "Fixture note", "model_preferences": {"model": "fixture"},
              "cc_switch": cards, "user_fields": ["alias", "note"]}
    with state.write() as tx:
        tx.put_meta("inventory", "config/settings", meta)
        entry = {"v": 1, "provider": "kimi", "entry_id": route.entry_id, "source": "fixture", "observed_us": observed}
        tx.put_meta("inventory", entry_key(route), {**entry, "settings": fields})
        tx.put_meta("inventory", program_key(route), {**entry, "status": "ok",
                    "settings": {"path": route.path, "version": "1.0.0", "auth": {"status": "authenticated"}}})
    with _mcp(state, None, settings={"agent_routes": routes}) as (mcp, _):
        report, wire = mcp.call("info", {"section": "agents"})
        assert report["cc_switch"] == {"consent": "yes", "source": "user", "observed_at": consent_at}
        [entry] = report["entries"]
        assert entry["note"]["value"] == fields["note"] and entry["model_preferences"] == fields["model_preferences"]
        assert b"private-fixture" not in wire
        with state.read() as db:
            [saved] = inventory(db, routes)["entries"]
            assert saved["cc_switch"] == cards and saved["alias"]["value"] == fields["alias"]
        with state.write() as tx:
            tx.put_meta("inventory", "config/settings", {**meta, "settings": {**meta["settings"], "cc_switch_consent": "no"}})
        report, _ = mcp.call("info", {"section": "agents"})
        assert report["cc_switch"]["consent"] == "no"
        with state.read() as db:
            assert inventory(db, routes)["entries"][0]["cc_switch"] is None


def test_modeb_task_service_advertises_live_steering(state):
    with closing(ModeBTaskService(state, {})) as service:
        assert service.steering_available is True


def _count(state):
    with state.read() as db:
        return db.execute("SELECT count(*),coalesce(max(published_seq),0) FROM call_audit").fetchone()[:]


def _wal_window(state):
    with state.write(notify=False):
        pass
    writer = state._writer
    writer.execute("PRAGMA wal_autocheckpoint=0")
    assert writer.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] == 0
    began = []
    writer.set_trace_callback(lambda sql: began.append(sql) if sql == "BEGIN IMMEDIATE" else None)
    return began


def _wal_frames(state):
    path = state.db_path.with_name(state.db_path.name + "-wal")
    if not path.exists() or not (size := path.stat().st_size):
        return 0
    with path.open("rb") as source:
        header = source.read(32)
    assert len(header) == 32 and int.from_bytes(header[8:12], "big") == 4096
    frames, remainder = divmod(size - 32, 4096 + 24)
    assert remainder == 0
    return frames


def test_1000_success_reads_do_not_open_a_writer_or_allocate_wal(state, capsys, monkeypatch):
    ref = _terminal(state, "ordinary")
    before = _count(state)
    meta = {"threadId": str(uuid4())}
    def rejected_probe(*_args, **_kwargs):
        pytest.fail("An ordinary MCP read tried to start a native program")

    monkeypatch.setattr(subprocess, "run", rejected_probe)
    with _mcp(state, ref, client="codex-mcp-client", codex_enabled=True) as (mcp, server):
        began = _wal_window(state)
        reads = (
            ("list_delegates", {}), ("tasks", {"scope": "mine", "view": "summary"}),
            ("status", {"task_id": ref.task_id}), ("wait", {"task_id": ref.task_id, "seconds": .001}),
            ("result", {"task_id": ref.task_id, "turn_id": ref.turn_id}),
            ("result", {"task_id": ref.task_id, "request_id": "request", "offset": 0}),
            ("artifact", {"task_id": ref.task_id, "relative_path": "note.md"}),
            ("info", {"section": "calls"}), ("info", {"section": "quota"}),
            ("info", {"section": "agents", "refresh": False, "provider": "kimi"}),
            ("info", {"section": "policy", "view": "summary"}),
            ("info", {"section": "source"}),
            ("info", {"section": "installation"}),
        )
        _cycle(lambda index: mcp.call(*reads[index % len(reads)], meta=meta))
    assert _count(state) == before
    assert len(began) == _wal_frames(state) == 0
    assert server.audit.snapshot()["ready"] == server.audit.snapshot()["dirty"] == 0
    with state.read() as db:
        assert not db.execute("SELECT 1 FROM state_meta WHERE ns='caller'").fetchone()
    with capsys.disabled():
        print("ordinary MCP reads=1000, new call_audit=0, WAL frames=0, BEGIN IMMEDIATE=0")


def test_1000_codex_proofs_have_a_separate_write_window(state, monkeypatch, capsys):
    ref = _terminal(state, "proof-load")
    thread = str(uuid4())
    context = fingerprint(host_context(os.environ))
    ticket = _subscribe(state, ref, thread, context)
    # Retain real broker decoration and stdout. Hold verification until all
    # 1,000 reads have observed the same outstanding original revisions.
    monkeypatch.setattr(modeb_codex.Observer, "start", lambda _self: None)
    before = _count(state)
    with _mcp(state, ref, client="codex-mcp-client", codex_enabled=True) as (mcp, _):
        began = _wal_window(state)
        _cycle(lambda _index: mcp.call("status", {"task_id": ref.task_id}, meta={"threadId": thread}))
    count, through = _count(state)
    assert count - before[0] == through - before[1] == 1000
    frames = _wal_frames(state)
    assert len(began) == 1000 and frames > 0
    with state.read() as db:
        assert db.execute("SELECT count(*) FROM call_audit WHERE read_candidate=1 AND class='host_proof'").fetchone()[0] == 1000
    assert _verify_reads(state, monotonic() + 5)
    with state.read() as db:
        assert read_meta(db, "host", "read-frontier")["published_seq"] == through
        assert {row["delivery_state"] for row in delivery_rows(db, ticket=ticket)} == {"consumed"}
    with capsys.disabled():
        print(f"Codex proof MCP reads=1000, new call_audit=1000, WAL frames={frames}, BEGIN IMMEDIATE=1000")


def _call(log, ref, thread, context, *, tool="status", rpc=1):
    call = AuditCall(log, rpc, tool, {}, {"name": "codex-mcp-client"}, {"threadId": thread}, monotonic_ns(), 0)
    if ref is not None:
        call.bind(**asdict(ref))
    call.host_session, call.host_context = thread, context
    return call


def _publish(log, call, *, status="flushed", body=None, short=False):
    body = body or {"state": "completed"}
    frame = _tool_body(call.rpc_id, body, False)
    call.body(body, False)
    call.written(status, len(frame), len(frame) - int(short), payload=frame)
    assert log._publish_or_defer(call)
    return frame


def _result(state, ticket):
    with state.read() as db:
        return {row["event_key"]: (row["delivery_state"], row["claim"], row["notification_id"])
                for row in delivery_rows(db, ticket=ticket)}


def test_disabled_codex_ceiling_keeps_unverified_reads_behind_the_frontier(state, monkeypatch):
    from chancery.state import modeb_audit

    op = _terminal(state, "ceiling-disabled", answer=None)
    thread, context = str(uuid4()), "wire"
    ticket = _subscribe(state, op, thread, context)
    log = ModeBAuditLog(state)
    call = _call(log, op, thread, context)
    call.codex_events = [(ticket, "completed", "terminal")]
    _publish(log, call)
    begin = _wal_window(state)
    with monkeypatch.context() as patch:
        patch.setattr(modeb_audit, "CODEX_CEILING_BYTES", None)
        assert _verify_reads(state, monotonic() + 1)
    assert not begin and _result(state, ticket)["completed"][0] == "pending"
    with state.read() as db:
        assert read_meta(db, "host", "read-frontier") is None
    assert _verify_reads(state, monotonic() + 1)
    assert _result(state, ticket)["completed"][0] == "consumed"


def test_codex_read_verifier_bounds_writer_wait_by_remaining_deadline(state, monkeypatch):
    op = _terminal(state, "verifier-deadline", answer=None)
    thread, context = str(uuid4()), "wire"
    ticket = _subscribe(state, op, thread, context)
    log = ModeBAuditLog(state)
    call = _call(log, op, thread, context)
    call.codex_events = [(ticket, "completed", "terminal")]
    _publish(log, call)
    original, waits = state.write, []

    def writer(**kwargs):
        waits.append(kwargs["timeout"])
        return original(**kwargs)

    monkeypatch.setattr(state, "write", writer)
    with original(notify=False):
        assert not _verify_reads(state, monotonic() - .01)
        assert waits == []
        assert not _verify_reads(state, monotonic() + .02)
    assert len(waits) == 1 and 0 < waits[0] <= .02
    assert _result(state, ticket)["completed"][0] == "pending"
    assert _verify_reads(state, monotonic() + 1)
    assert _result(state, ticket)["completed"][0] == "consumed"


def test_two_connections_short_write_wrong_thread_wire_and_next_reminder(state, peer):
    context = fingerprint(host_context(os.environ))
    thread_a, thread_b = str(uuid4()), str(uuid4())
    op_a, op_b = _terminal(state, "a", answer=None), _terminal(state, "b", answer=None)
    ticket_a = _subscribe(state, op_a, thread_a, context)
    ticket_b = _subscribe(state, op_b, thread_b, context)
    a, b = ModeBAuditLog(state), ModeBAuditLog(peer)
    target = (ticket_a, "completed", "terminal")
    own = (ticket_b, "completed", "terminal")

    def write(log, ref, thread, observation, *, wire=context, short=False):
        call = _call(log, ref, thread, wire)
        call.codex_events = [observation]
        _publish(log, call, short=short)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(write, a, op_a, thread_a, target, short=True)
        second = pool.submit(write, b, op_a, thread_b, target)
        first.result()
        second.result()
    write(a, op_a, "invalid-thread", target)
    write(a, op_a, thread_a, target, wire="wrong-wire")
    assert _verify_reads(state, monotonic() + 3)
    assert _result(state, ticket_a)["completed"][0] == "pending"
    assert _result(state, ticket_b)["completed"][0] == "pending"
    assert a.page("kimi", None, 100)["latest_audit_failure"]["audit_errors"] == [
        {"stage": "stdout", "code": "incomplete_stdout"},
    ]

    # Create a real question request plus an independently bound terminal for B.
    question = _reserve(state, "question")
    request = "question"
    with state.leases.try_acquire("task", question.task_id, owner_id="writer") as lease:
        with state.write() as tx:
            owner = tx.claim_owner(question.task_id, 0, lease=lease)
            native = NativeBinding("profile", "question-session", "question-conn", owner.epoch, 1, "question-turn")
            question = tx.bind_turn(question, native, {}, lease=lease)
            wire = dumps({"jsonrpc": "2.0", "id": 7, "method": "session/request_permission", "params": {}}).encode()
            tx.record_interaction(question, part="request", conn=native.connection_id,
                                  method="session/request_permission", rpc=7, body=wire, seq=1, generation=1,
                                  request_id=request, binding={"kind": "question"})
            state.notification_store.publish_event(tx, question, "needs_interaction", "1",
                                                   {"request_id": request, "generation": 1, "kind": "question"})
    question_ticket = _subscribe(state, question, thread_a, context)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(write, a, question, thread_a, (question_ticket, "needs_interaction", "1"))
        second = pool.submit(write, b, op_b, thread_b, own)
        first.result()
        second.result()
        checks = [pool.submit(_verify_reads, handle, monotonic() + 3) for handle in (state, peer)]
        assert all(result.result() for result in checks)
    phase, claim, _ = _result(state, question_ticket)["needs_interaction"]
    assert phase == "host_received" and claim and json.loads(claim)["recipient"]["conn"] == a.connection_id
    assert _result(state, ticket_b)["completed"][0] == "consumed"
    assert _result(state, ticket_a)["completed"][0] == "pending"
    output = BytesIO()
    for event in ("UserPromptSubmit", "Stop"):
        codex.hook(state.root, {"hook_event_name": event, "session_id": thread_a, "turn_id": "host-turn",
                               "stop_hook_active": False}, output)
    assert _result(state, ticket_a)["completed"][0] == "host_received"
    assert json.loads(output.getvalue())["decision"] == "block"
    group = json.loads(output.getvalue())["reason"].split("wait ", 1)[1]
    notice = json.loads(group)["notification_id"]
    call = _call(a, None, thread_a, context, tool="wait")
    reply = modeb_codex.read_notice(state, call, notice, offset=0)
    assert [item["operation_id"] for item in reply["pending"]] == [op_a.operation_id]
    _publish(a, call, body=reply)
    assert _verify_reads(state, monotonic() + 3)
    assert _result(state, ticket_a)["completed"][0] == "consumed"
    assert not list((state.store / "pending-host").iterdir())


def test_wait_registration_uses_live_lease_and_is_removed_with_publication(state):
    op = _terminal(state, "wait", answer=None)
    thread, context = str(uuid4()), fingerprint(host_context(os.environ))
    _subscribe(state, op, thread, context)
    log = ModeBAuditLog(state)
    broker = Broker(state, {}, log.connection_id, command="chancery", state_dir=state.root, codex_enabled=True)
    call = _call(log, op, thread, context, tool="wait")
    try:
        broker.begin(call, {"task_id": op.task_id, "seconds": 1})
        assert call.host_wait_registered
        with state.read() as db:
            assert pending_waits(state, db, thread, context) == ({op.task_id}, [])
        _publish(log, call)
        with state.read() as db:
            assert pending_waits(state, db, thread, context) == (set(), [])
        orphan = _call(log, op, thread, context, tool="wait")
        broker.begin(orphan, {"task_id": op.task_id, "seconds": 1})
    finally:
        broker.stop()
    with state.read() as db:
        assert pending_waits(state, db, thread, context) == (set(), [f"wait/{orphan.invocation_id}"])
    assert a_class(log, call.invocation_id) == "host_proof"


def a_class(log, invocation):
    return next(row["class"] for row in log.page(None, None, 100)["records"] if row["invocation_id"] == invocation)


def test_calls_cursor_and_same_key_rejections(state, tmp_path):
    ref = _terminal(state, "seed")
    args = {"provider": "kimi", "workspace": "workspace", "instruction": "dispatch prompt", "request_key": "original"}
    with _mcp(state, ref) as (mcp, server):
        first, _ = mcp.call("dispatch", args)
        repeat, _ = mcp.call("dispatch", args)
        denied, _ = mcp.call("dispatch", {**args, "instruction": "different private prompt"}, error=True)
    assert first["operation_id"] == repeat["operation_id"] and repeat["replayed"]
    assert denied["code"] == "conflict"
    audit = server.audit
    page = audit.page("kimi", None, 1)
    assert page["coverage"] == COVERAGE
    cursor = page["next_cursor"]
    assert decode_cursor(cursor) == ["mode-b/2", state.generation.root_id, state.generation.install_epoch, "kimi",
                                      page["through_seq"], page["records"][0]["published_seq"]]
    records = audit.page("kimi", None, 10)["records"]
    assert [row["class"] for row in records] == ["failure", "mutation", "mutation"]
    assert all(row["identity"]["request_key"] == "original" for row in records)
    assert all("private prompt" not in dumps(row) for row in records)
    assert page["latest_audit_failure"]["invocation_id"] == records[0]["invocation_id"]
    with state.read() as db:
        assert read_meta(db, "host", "last-failure/kimi")["invocation_id"] == records[0]["invocation_id"]
    assert len(audit.page("kimi", cursor, 10)["records"]) == 2
    with pytest.raises(ToolError, match="another selection"):
        audit.page("codex", cursor, 1)
    with ModeBState.initialize(tmp_path / "other") as other, pytest.raises(ToolError, match="another selection"):
        ModeBAuditLog(other).page("kimi", cursor, 1)
    generation = state.generation
    try:
        state.generation = replace(generation, install_epoch=generation.install_epoch + 1)
        with pytest.raises(ToolError, match="another selection"):
            audit.page("kimi", cursor, 1)
    finally:
        state.generation = generation


def _until(check):
    deadline = monotonic() + 6
    while not (answer := check()):
        assert monotonic() < deadline
        sleep(.01)
    return answer


def test_failed_publication_is_visible_while_busy_and_can_be_retried(state):
    log = ModeBAuditLog(state)
    log.start()
    call = _call(log, None, str(uuid4()), "wire")
    call.body({"state": "completed"}, False)
    needs_persistence(call, "host_proof")
    try:
        with ModeBState.open(state.root) as peer, peer.write():
            wire = _tool_body(1, {"state": "completed"}, False)
            call.written("flushed", len(wire), len(wire), payload=wire)
            failure = _until(lambda: log.page(None, None, 10)["latest_audit_failure"])
            assert failure["pending"] and failure["invocation_id"] == call.invocation_id
            assert _count(state) == (0, 0)
        _until(lambda: _count(state)[0])
        assert a_class(log, call.invocation_id) == "failure"
        before = log.page(None, None, 1)["records"][0]
        call.record_error("late", "native_observation_unavailable", "private stderr")
        _until(lambda: _count(state)[0] == 2)
        records = log.page(None, None, 10)["records"]
        assert records[1] == before
        assert records[0]["identity"]["lineage"]["invocation_id"] == call.invocation_id
        assert "private stderr" not in dumps(records)
    finally:
        log.close(3)


def test_pending_host_is_private_fsynced_and_recovered_by_nonce(state, monkeypatch):
    thread = str(uuid4())
    context = fingerprint(host_context(os.environ))
    payload = {"session_id": thread, "turn_id": "t1", "hook_event_name": "UserPromptSubmit"}
    codex.hook(state.root, payload, BytesIO())
    operations = []
    actual_fsync = os.fsync
    actual_unlink = Path.unlink

    def sync(fd):
        operations.append(("fsync", os.fstat(fd).st_mode & 0o777))
        actual_fsync(fd)

    def unlink(path, *args, **kwargs):
        if path.parent == state.store / "pending-host":
            operations.append(("unlink", path.name))
        return actual_unlink(path, *args, **kwargs)

    with monkeypatch.context() as track:
        track.setattr(os, "fsync", sync)
        track.setattr(Path, "unlink", unlink)
        with ModeBState.open(state.root) as peer, peer.write():
            codex.hook(state.root, {**payload, "hook_event_name": "Interrupt"}, BytesIO())
        directory = state.store / "pending-host"
        path, = directory.iterdir()
        saved = path.read_bytes()
        before = _count(state)
        assert path.stat().st_mode & 0o777 == 0o600
        assert directory.stat().st_mode & 0o777 == 0o700
        assert operations[-2:] == [("fsync", 0o600), ("fsync", 0o700)]
        modeb_codex.recover_ends(state)
        assert operations[-2:] == [("unlink", path.name), ("fsync", 0o700)]
        assert not path.exists()
        fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(saved)
        modeb_codex.recover_ends(state)
    assert not path.exists()
    assert _count(state)[0] == before[0] + 1
    with state.read() as db:
        assert modeb_codex._turn(db, state, thread, context)[2] == "interrupted"
        assert db.execute("SELECT count(*) FROM call_audit WHERE tool='codex_interrupt'").fetchone()[0] == 1
    assert {path.name for path in (state.root / "locks").iterdir()} == {"maintenance.lock", "registry.lock"}


def test_transcript_schema_only_accepts_issued_sources_for_native_view(state):
    properties = TOOL_SCHEMAS["result"]["properties"]
    assert properties["transcript_view"]["enum"] == ["summary", "native"]
    assert "source_ref" in properties
    for bad in ({"transcript_view": "summary"}, {"section": "transcript", "turn_id": "t", "transcript_view": "native"},
                {"section": "transcript", "turn_id": "t", "source_ref": "source"}):
        with pytest.raises(ToolError):
            validate("result", {"task_id": "task", **bad})
    ref = _terminal(state, "transcript")
    with _mcp(state, ref) as (mcp, _):
        args = {"task_id": ref.task_id, "turn_id": ref.turn_id, "section": "transcript",
                "transcript_view": "native", "source_ref": {"source_id": "snapshot"}}
        body, _ = mcp.call("result", args)
        assert body["source_ref"] == args["source_ref"] and body["transcript_view"] == "native"


@pytest.mark.parametrize("compact,chars", [(False, 0), (True, 0), (False, 16), (True, 16), (False, 1)])
def test_inline_and_compact_are_independent(state, compact, chars):
    ref = _terminal(state, "receipt")
    settings = {"inline_answer_chars": chars}
    if compact:
        settings["receipt_format"] = "compact-v1"
    before = _count(state)
    with _mcp(state, ref, options=settings) as (mcp, _):
        body, frame = mcp.call("status", {"task_id": ref.task_id})
    raw = _Tasks(state, ref).call("status", {}, None)
    if not compact and not chars:
        assert body == raw and frame == _tool_body(2, raw, False)
    assert ("operation" in body) is not compact
    assert ("receipt_format" in body) is compact
    assert ("inline_answer" in body) is (chars >= 3)
    assert ("answer_read" in body) is (chars == 1)
    if chars >= 3:
        inline = body["inline_answer"]
        assert inline == {"text": "短正文", "turn_id": ref.turn_id, "snapshot_sha256": sha256("短正文".encode()).hexdigest(),
                          "eof": True, "final": True}
    assert _count(state) == before
    with pytest.raises(ValueError):
        ReceiptOptions.read({"inline_answer_chars": 513})


def test_compact_wakeups_keep_each_ticket_and_exact_wire(state):
    log = ModeBAuditLog(state)
    first, second = _terminal(state, "first"), _terminal(state, "second")
    session = str(uuid4())
    tickets = [_subscribe(state, ref, session, session, host="claude", connection=log.connection_id)
               for ref in (first, second)]
    items = [{**asdict(ref), "claude_wakeup": {**asdict(ref), "ticket": ticket, "invocation_id": "unbound"}}
             for ref, ticket in zip((first, second), tickets)]
    params = {"hook_event_name": "PostToolUse", "session_id": session, "tool_name": "mcp__fixture__wait",
              "tool_use_id": "tool-use"}
    call = AuditCall(log, 7, "wait", {}, {"name": "claude-code"}, {"claudecode/toolUseId": "tool-use"}, monotonic_ns(), 0)
    call.host_session = call.host_context = session
    for item in items:
        item["claude_wakeup"]["invocation_id"] = call.invocation_id
    legacy = {"completed": [*items, items[0]]}
    opts = ReceiptOptions("compact-v1")
    compact = opts.apply(state, call, legacy)
    assert len(compact["claude_wakeups"]) == 2
    assert len(_tool_body(7, compact, False)) < len(_tool_body(7, legacy, False))
    for body in (legacy, compact):
        hook = {**params, "tool_response": [{"type": "text", "text": dumps(body)}]}
        parsed = claude.hook_payload(hook, "consume", "fixture")
        assert {(row[2]["ticket"], row[1]["operation_id"]) for row in parsed} == set(
            zip(tickets, (first.operation_id, second.operation_id)))
    call.claude_wakeup = True
    call.record_host_reply(fingerprint(compact), None)
    wire = _publish(log, call, body=compact)
    info = log.page(None, None, 1)["records"][0]["output"]
    assert info["wire_sha256"] == sha256(wire).hexdigest()
    assert info["frame_bytes"] == info["bytes_written"] == len(wire)
    from chancery.api.receipts import matches_frame

    assert matches_frame(7, hook, info)
    hook["tool_response"][0]["text"] += " "
    assert not matches_frame(7, hook, info)


_CRASH_WRITER = """
import sys
from contextlib import ExitStack
from time import monotonic_ns, sleep
from chancery.api.stdio import _tool_body
from chancery.state.modeb_audit import AuditCall, ModeBAuditLog, _verify_read_batch
from chancery.state.modeb_store import ModeBState, Ref

root, phase, task, op, turn, thread, context, ticket, invocation = sys.argv[1:]
ref = Ref(task, op, turn, "kimi")
with ModeBState.open(root) as state, ExitStack() as leases, state.write() as tx:
    if phase == "publish":
        log = ModeBAuditLog(state)
        call = AuditCall(log, 1, "status", {}, {"name": "codex-mcp-client"}, {"threadId": thread},
                         monotonic_ns(), 0)
        call.invocation_id = invocation
        call.bind(provider="kimi", task_id=task, operation_id=op, turn_id=turn)
        call.host_session, call.host_context = thread, context
        call.codex_events = [(ticket, "completed", "terminal")]
        call.publication_events = [(ref, "progress", "crash-publication", {"kind": "progress"})]
        frame = _tool_body(1, {"state": "completed"}, False)
        call.written("flushed", len(frame), len(frame), payload=frame)
        log._write_publication(tx, call, call.publication())
    else:
        _verify_read_batch(tx, state, None, leases)
    print("uncommitted", flush=True)
    sleep(30)
"""


def _kill_before_commit(state, phase, op, thread, context, ticket, invocation):
    args = [sys.executable, "-c", _CRASH_WRITER, str(state.root), phase, op.task_id, op.operation_id, op.turn_id,
            thread, context, ticket, invocation]
    with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        try:
            ready, _, _ = select.select([child.stdout], [], [], 8)
            assert ready, "Child did not reach the commit barrier"
            marker = child.stdout.readline()
            if marker != b"uncommitted\n":
                assert marker == b"uncommitted\n", child.stderr.read().decode()
        finally:
            child.kill()
            child.wait(timeout=5)


def test_sigkill_at_publication_and_verification_commit_boundaries(state):
    op = _terminal(state, "crash", answer=None)
    thread, context = str(uuid4()), fingerprint(host_context(os.environ))
    ticket = _subscribe(state, op, thread, context)
    invocation = uuid4().hex
    before = _count(state)
    _kill_before_commit(state, "publish", op, thread, context, ticket, invocation)
    assert _count(state) == before
    assert set(_result(state, ticket)) == {"completed"}

    log = ModeBAuditLog(state)
    call = _call(log, op, thread, context)
    call.invocation_id = invocation
    call.codex_events = [(ticket, "completed", "terminal")]
    call.publication_events = [(op, "progress", "after-restart", {"kind": "progress"})]
    _publish(log, call)
    assert set(_result(state, ticket)) == {"completed", "progress"}
    _kill_before_commit(state, "verify", op, thread, context, ticket, invocation)
    assert _result(state, ticket)["completed"][0] == "pending"
    with ModeBState.open(state.root) as recovered:
        with recovered.read() as db:
            assert read_meta(db, "host", "read-frontier") is None
        assert _verify_reads(recovered, monotonic() + 2)
        assert _result(recovered, ticket)["completed"][0] == "consumed"
        assert _result(recovered, ticket)["progress"][0] == "pending"
        with recovered.read() as db:
            assert read_meta(db, "host", "read-frontier")["published_seq"] == before[1] + 1


def test_codex_group_page_only_proves_items_in_that_page(state, monkeypatch):
    from chancery.hosts.modeb_codex import _deliver

    thread, context = str(uuid4()), fingerprint(host_context(os.environ))
    tickets = [_subscribe(state, _terminal(state, f"page-{i}", answer=None), thread, context) for i in range(5)]
    with monkeypatch.context() as ceiling:
        ceiling.setattr(modeb_codex, "CODEX_CEILING_BYTES", 1600)
        buffer = BytesIO()
        payload = {"session_id": thread, "turn_id": "same", "hook_event_name": "UserPromptSubmit"}
        codex.hook(state.root, payload, buffer)
        codex.hook(state.root, {**payload, "hook_event_name": "Stop", "stop_hook_active": False}, buffer)
        group_id = json.loads(json.loads(buffer.getvalue())["reason"].split("wait ", 1)[1])["notification_id"]
        args = {"notification_id": group_id}
        log = ModeBAuditLog(state)
        while args:
            offset = args.get("notification_offset", 0)
            call = _call(log, None, thread, context, tool="wait")
            body = modeb_codex.read_notice(state, call, group_id, offset=offset)
            assert body["pending"]
            if offset == 0:
                assert body.get("next_read"), body
            _publish(log, call, body=body)
            assert _verify_reads(state, monotonic() + 2)
            consumed = sum(_result(state, ticket)["completed"][0] == "consumed" for ticket in tickets)
            assert consumed == offset + len(body["pending"])
            args = body.get("next_read", {}).get("arguments")
        assert not _deliver(state, thread, context, stop_output=BytesIO())


@pytest.mark.parametrize("attachment", ["none", "answer_read", "inline_answer"])
def test_codex_notification_receipt_options_respect_exact_stdout_limit(state, monkeypatch, attachment):
    from chancery.api import receipts
    from chancery.state import modeb_audit

    answer = "已核对原始记录。" * 40
    op = _terminal(state, "notification-budget", answer=answer)
    thread, context, group = str(uuid4()), fingerprint(host_context(os.environ)), uuid4().hex
    ticket = _subscribe(state, op, thread, context)
    notice = _result(state, ticket)["completed"][2]
    with state.write() as tx:
        tx.put_meta("host", f"notice-group/{group}", {"v": 1, "install_epoch": state.generation.install_epoch,
                    "host": "codex", "session": thread, "context": context, "events": [notice]})
    call = _call(ModeBAuditLog(state), None, thread, context, tool="wait", rpc=2)
    expected = modeb_codex.read_notice(state, call, group, offset=0)
    if attachment != "none":
        expected["receipt_format"] = "compact-v1"
        item, = expected["pending"]
        if attachment == "answer_read":
            item[attachment] = {"tool": "result", "arguments": {"task_id": op.task_id, "turn_id": op.turn_id,
                                                                "section": "answer"}}
        else:
            item[attachment] = {"turn_id": op.turn_id, "snapshot_sha256": sha256(answer.encode()).hexdigest(),
                                "text": answer, "final": True, "eof": True}
    ceiling = len(_tool_body(2, expected, False))
    for module in (modeb_codex, modeb_audit, receipts):
        monkeypatch.setattr(module, "CODEX_CEILING_BYTES", ceiling)
    monkeypatch.setattr(modeb_codex.Observer, "start", lambda _self: None)
    with _mcp(state, op, client="codex-mcp-client", codex_enabled=True,
              options={"receipt_format": "compact-v1", "inline_answer_chars": 512}) as (mcp, _):
        body, wire = mcp.call("wait", {"notification_id": group}, meta={"threadId": thread})
        assert body == expected and len(wire) == ceiling
    assert _verify_reads(state, monotonic() + 2)
    assert _result(state, ticket)["completed"][0] == "consumed"


def test_dsh_scheduled_short_stdout_is_unknown_and_does_not_consume(state):
    op = _terminal(state, "scheduled", answer=None)
    log = ModeBAuditLog(state)
    ticket = _subscribe(state, op, None, None, host="dsh", connection=log.connection_id, channel="scheduled_check")
    broker = Broker(state, {"dsh_web_scheduled_check": True}, log.connection_id, command="chancery",
                    state_dir=state.root, codex_enabled=False)
    call = AuditCall(log, 1, "wait", {}, {"name": "dsh-mcp-client"}, {}, monotonic_ns(), 0)
    reply = broker.read(call, ticket, offset=0)
    broker.record_reply(call, reply)
    _publish(log, call, short=True, body=reply)
    assert _result(state, ticket)["completed"][0] == "delivery_unknown"
    assert a_class(log, call.invocation_id) == "failure"
    assert {path.name for path in (state.root / "locks").iterdir()} == {"maintenance.lock", "registry.lock"}


def test_kimi_native_watch_receipt_consumed_on_origin_mcp_only(state):
    from chancery.hosts.modeb_watch import run_ticket

    op = _terminal(state, "watch", answer=None)
    log = ModeBAuditLog(state)
    session = "fixture-session"
    ticket = _subscribe(state, op, session, None, host="kimi", connection=log.connection_id)
    output = BytesIO()
    assert run_ticket(state.root, ticket, output, environ={"KIMI_CODE_SESSION_ID": session}) == 0
    notice = _result(state, ticket)["completed"][2]
    assert json.loads(output.getvalue())["read"]["arguments"]["notification_id"] == notice
    assert _result(state, ticket)["completed"][0] == "host_received"
    broker = Broker(state, {}, log.connection_id, command="chancery", state_dir=state.root, codex_enabled=False)
    other = AuditCall(ModeBAuditLog(state), 1, "wait", {}, {"name": "kimi-code"}, {}, monotonic_ns(), 0)
    with pytest.raises(ToolError, match="originating host"):
        broker.read(other, notice, offset=0)
    call = AuditCall(log, 1, "wait", {}, {"name": "kimi-code"}, {}, monotonic_ns(), 0)
    body = broker.read(call, notice, offset=0)
    broker.record_reply(call, body)
    _publish(log, call, body=body)
    assert _result(state, ticket)["completed"][0] == "consumed"


@pytest.mark.parametrize("host", ["dsh", "kimi"])
@pytest.mark.parametrize("changed", ["paused", "closed", "consumed", "token"])
def test_delivery_publication_skips_replaced_scope_and_releases_reservation(state, host, changed):
    from chancery.hosts.modeb_watch import run_ticket

    op = _terminal(state, "publication-race", answer=None)
    log = ModeBAuditLog(state)
    is_watch = host == "kimi"
    ticket = _subscribe(state, op, "fixture-session" if is_watch else None, None, host=host,
                        connection=log.connection_id, channel="event_wake" if is_watch else "scheduled_check")
    broker = Broker(state, {"dsh_web_scheduled_check": not is_watch}, log.connection_id, command="chancery",
                    state_dir=state.root, codex_enabled=False)
    notice = _result(state, ticket)["completed"][2]
    if is_watch:
        assert run_ticket(state.root, ticket, BytesIO(), environ={"KIMI_CODE_SESSION_ID": "fixture-session"}) == 0
    call = AuditCall(log, 1, "wait", {}, {"name": "kimi-code" if is_watch else "dsh-mcp-client"}, {}, monotonic_ns(), 0)
    reply = broker.read(call, notice if is_watch else ticket, offset=0)
    broker.record_reply(call, reply)
    assert call.publish_effect is not None and log.reserve(call, "wait")
    with state.write() as tx:
        if changed in ("paused", "closed"):
            tx._db.execute("UPDATE subscription SET state=? WHERE ticket=?", (changed, ticket))
        elif changed == "consumed":
            tx._db.execute("UPDATE delivery SET state='consumed',consumption='{}' WHERE notification_id=?", (notice,))
        else:
            tx._db.execute("UPDATE delivery SET claim=json_set(claim,'$.token','replacement') WHERE notification_id=?",
                           (notice,))
    expected = _result(state, ticket)["completed"]
    _publish(log, call, body=reply)
    assert _result(state, ticket)["completed"] == expected
    assert a_class(log, call.invocation_id) == "host_proof"
    failure = log.page(None, None, 10)["latest_audit_failure"]
    assert failure["audit_errors"] == [{"stage": "host", "code": "notification_delivery_changed"}]
    assert log.snapshot()["retrying"] == 0 and call.invocation_id not in log._reserved
    assert not call.finalizers and {item.name for item in (state.root / "locks").iterdir()} == {
        "maintenance.lock", "registry.lock",
    }


def test_permanent_publication_effect_rolls_back_once_and_frees_delivery_lease(state):
    op = _terminal(state, "permanent-effect", answer=None)
    log = ModeBAuditLog(state)
    ticket = _subscribe(state, op, None, None, host="dsh", connection=log.connection_id, channel="scheduled_check")
    broker = Broker(state, {"dsh_web_scheduled_check": True}, log.connection_id, command="chancery",
                    state_dir=state.root, codex_enabled=False)
    call = AuditCall(log, 1, "wait", {}, {"name": "dsh-mcp-client"}, {}, monotonic_ns(), 0)
    reply = broker.read(call, ticket, offset=0)
    broker.record_reply(call, reply)
    effects = []

    def fail(tx, *_):
        effects.append(True)
        tx.record_outcome(op, "failed", {"source": "fixture"})

    call.publish_effect = fail
    assert log.reserve(call, "wait") and call.finalizers
    wire = _publish(log, call, body=reply)
    records = log.page(None, None, 10)["records"]
    saved = next(row for row in records if row["invocation_id"] == call.invocation_id)
    assert saved["class"] == "failure" and saved["output"]["stage"] == "publish_effect"
    assert saved["output"]["wire_sha256"] == sha256(wire).hexdigest()
    assert effects == [True] and log.snapshot()["retrying"] == 0 and call.invocation_id not in log._reserved
    phase, _, notice = _result(state, ticket)["completed"]
    assert phase == "claimed" and not call.finalizers
    with state.leases.try_acquire("host", f"delivery:{notice}") as lease, state.write() as tx:
        assert state.notification_store.recover_delivery(tx, notice, lease=lease)


@pytest.mark.parametrize("tool,claimed", [("status", True), ("status", False), ("wait", False), ("result", False)])
def test_claude_hook_rechecks_wire_and_session_across_mcp_connections(state, tool, claimed, monkeypatch):
    from chancery.hosts.modeb_watch import deliver_one
    from chancery.state.modeb_store import DeliveryReceipt

    original_write = state.write

    def hook_while_busy(mode, payload):
        attempts = 0

        def contended(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise ModeBError("busy", "A different Mode B writer holds the transaction")
            return original_write(*args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(state, "write", contended)
            assert claude.hook(state, mode, payload, BytesIO(), service="fixture") == 0
        assert attempts == 2

    session = str(uuid4())
    for opts in (ReceiptOptions(), ReceiptOptions("compact-v1")):
        op = _terminal(state, "hook-" + str(opts.receipt_format), answer=None)
        log = ModeBAuditLog(state)
        ticket = _subscribe(state, op, session, session, host="claude", connection=uuid4().hex)
        if claimed:
            with state.read() as db:
                row, = delivery_rows(db, ticket=ticket)
            assert deliver_one(state, row, None, monotonic() + 2, make_frame=lambda *_: b"fixture",
                               write_frame=lambda _, frame, deadline: DeliveryReceipt(len(frame), len(frame), True))
        before = {"hook_event_name": "PreToolUse", "tool_name": f"mcp__fixture__{tool}",
                  "session_id": session, "tool_use_id": uuid4().hex}
        hook_while_busy("identity", before)
        broker = Broker(state, {"claude_hook_wake": True}, log.connection_id, command="chancery",
                        state_dir=state.root, codex_enabled=False)
        call = AuditCall(log, 1, tool, {}, {"name": "claude-code"},
                         {"claudecode/toolUseId": before["tool_use_id"]}, monotonic_ns(), 0)
        broker.begin(call, {"task_id": op.task_id})
        call.bind(**asdict(op))
        raw = _Tasks(state, op).call("result" if tool == "result" else "status", {}, call)
        if tool == "wait":
            raw = {"completed": [raw]}
        body = opts.apply(state, call, broker.decorate(call, raw))
        assert call.delivery_proofs == [_result(state, ticket)["completed"][2]]
        broker.record_reply(call, body)
        _publish(log, call, body=body)
        hook = {**before, "hook_event_name": "PostToolUse", "tool_response": [{"type": "text", "text": dumps(body) + " "}]}
        claude.hook(state, "consume", hook, BytesIO(), service="fixture")
        expected = "host_received" if claimed else "pending"
        assert _result(state, ticket)["completed"][0] == expected
        hook["tool_response"][0]["text"] = dumps(body)
        claude.hook(state, "consume", {**hook, "session_id": str(uuid4())}, BytesIO(), service="fixture")
        assert _result(state, ticket)["completed"][0] == expected
        hook_while_busy("consume", hook)
        assert _result(state, ticket)["completed"][0] == "consumed"


def test_claude_watch_retry_reconciles_a_busy_delivery_without_resending(state, monkeypatch):
    session = str(uuid4())
    op = _terminal(state, "busy-watch", answer=None)
    ticket = _subscribe(state, op, session, session, host="claude")
    output = BytesIO()
    original_write = state.write
    failed_after_delivery = False

    def frame(stream, data, _deadline):
        stream.write(data)
        return claude._WriteOutcome.COMPLETE

    def contended(*args, **kwargs):
        nonlocal failed_after_delivery
        if output.tell() and not failed_after_delivery:
            failed_after_delivery = True
            raise ModeBError("busy", "Delivery receipt writer is busy")
        return original_write(*args, **kwargs)

    monkeypatch.setattr(claude, "_write_frame", frame)
    monkeypatch.setattr(state, "write", contended)
    assert claude.hook(state, "watch", {"session_id": session}, output, deadline=monotonic() + 3) == 0
    assert failed_after_delivery and len(output.getvalue().splitlines()) == 1
    assert _result(state, ticket)["completed"][0] == "delivery_unknown"


@pytest.mark.parametrize("mode,hook_event", [("identity", "PreToolUse"), ("catchup", "UserPromptSubmit")])
def test_claude_foreground_catchup_reports_the_hook_event(state, monkeypatch, mode, hook_event):
    session = str(uuid4())
    op = _terminal(state, "foreground", answer=None)
    ticket = _subscribe(state, op, session, session, host="claude")
    output = BytesIO()

    def write_frame(stream, data, _deadline):
        stream.write(data)
        return claude._WriteOutcome.COMPLETE

    monkeypatch.setattr(claude, "_write_frame", write_frame)
    payload = {"hook_event_name": hook_event, "session_id": session, "tool_name": "mcp__fixture__status",
               "tool_use_id": uuid4().hex}
    assert claude.hook(state, mode, payload, BytesIO(), stdout=output, service="fixture") == 0
    context = json.loads(output.getvalue())["hookSpecificOutput"]
    assert context["hookEventName"] == hook_event
    assert json.loads(context["additionalContext"])["ref"]["operation_id"] == op.operation_id
    assert _result(state, ticket)["completed"][0] == "host_received"


def test_claude_foreground_catchup_does_not_wait_for_active_task(state, monkeypatch):
    class ForegroundEvent(Event):
        def wait(self, timeout=None):
            pytest.fail("Foreground catch-up waited for an active task")

    session = str(uuid4())
    op = _reserve(state, "active-foreground")
    ticket = _subscribe(state, op, session, session, host="claude")
    row, pending = modeb_claude._rows(state, ticket)
    assert row["active"] and not pending
    monkeypatch.setattr(modeb_claude, "Event", ForegroundEvent)
    output = BytesIO()
    payload = {"hook_event_name": "PreToolUse", "session_id": session, "tool_name": "mcp__fixture__status",
               "tool_use_id": uuid4().hex}
    assert claude.hook(state, "identity", payload, BytesIO(), stdout=output, service="fixture") == 0
    assert not output.getvalue()


def test_agy_catalog_cache_and_quota_refresh_are_audited_only_when_due(state, tmp_path, monkeypatch):
    from chancery.agents import probe
    from chancery.agents.quota import QuotaResult
    from chancery.agents.quota_service import QuotaService

    executable = tmp_path / "program"
    executable.write_text("fixture")
    executable.chmod(0o700)
    route = Route("agy", "fixture-home", "acp", str(executable), "fixture")
    calls = []

    def inspect(*args, **kwargs):
        calls.append("agy-menu")
        return {"status": "timeout"}

    monkeypatch.setattr(probe, "probe_agy_models", inspect)
    probes = AgyProbes(state, route)
    assert probes.read("menu") == {}
    attempted = probes.run("menu", timeout=1)
    assert attempted["attempt"]["status"] == "timeout"
    assert probes.run("menu", timeout=1) == attempted and calls == ["agy-menu"]
    with state.read() as db:
        cache = read_meta(db, "inventory", f"probe/agy-menu-{probes.key}")
    assert cache["cooldown_us"] > cache["observed_us"]
    assert {path.name for path in (state.root / "locks").iterdir()} == {"maintenance.lock", "registry.lock"}
    assert ModeBAuditLog(state).page("agy", None, 1)["latest_audit_failure"]["audit_errors"][0]["code"] == "timeout"

    ref = _terminal(state, "quota", answer=None)

    def refresh(*args):
        calls.append("quota")
        return QuotaResult(reason="method_unsupported")

    monkeypatch.setattr(QuotaService, "_probe", refresh)
    args = {"section": "quota", "provider": "agy"}
    with _mcp(state, ref, settings={"agent_routes": {"agy": route}}) as (mcp, server):
        mcp.call("info", {**args, "refresh": False})
        assert calls == ["agy-menu"]
        mcp.call("info", {**args, "refresh": True})
        mcp.call("info", {**args, "refresh": True})
        mcp.call("info", args)
    assert calls == ["agy-menu", "quota"]
    rows = server.audit.page("agy", None, 10)["records"]
    assert [row["class"] for row in rows] == ["mutation", "failure", "failure"]
    assert rows[1]["output"]["stage"] == "quota_probe"


def test_agy_watch_requires_origin_lease_session_and_credential(state, monkeypatch):
    from chancery.hosts import agy, modeb_watch
    from chancery.hosts.broker import HostBroker
    from chancery.hosts.modeb_watch import run_ticket

    monkeypatch.setattr(agy, "native_owner", lambda: {"pid": 1, "stamp": "fixture"})
    monkeypatch.delenv("ANTIGRAVITY_CONVERSATION_ID", raising=False)
    op = _terminal(state, "agy-watch", answer=None)
    log = ModeBAuditLog(state)
    broker = HostBroker(state, {}, log.connection_id)
    call = AuditCall(log, 1, "dispatch", {}, {"name": "antigravity-client"}, {}, monotonic_ns(), 0)
    response = broker.decorate(call, asdict(op))
    _publish(log, call, body=response)
    receipt = response["notification"]
    ticket = receipt["ticket"]
    assert receipt["state"] == "pending_binding" and not receipt["can_end_turn"]
    command = shlex.split(receipt["host_action"]["arguments"]["CommandLine"])
    ticket_secret = command[command.index("--ticket") + 1]
    watch_env = {"ANTIGRAVITY_CONVERSATION_ID": "fixture-conversation"}
    try:
        assert modeb_watch._bind(state, ticket, "wrong", watch_env) is None
        out = BytesIO()
        assert run_ticket(state.root, ticket_secret, out, environ=watch_env) == 0
        result = json.loads(out.getvalue())
        read = result["read"]["arguments"]["notification_id"]
        notice = _result(state, ticket)["completed"][2]
        with state.read() as db:
            row, = delivery_rows(db, notice=notice)
            saved = json.loads(row["claim"])
            assert saved["token"] not in read
        read_call = AuditCall(log, 2, "wait", {}, {"name": "antigravity-client"}, {}, monotonic_ns(), 0)
        with pytest.raises(ToolError, match="conversation"):
            broker.read(read_call, notice + "." + saved["token"], offset=0)
        payload = broker.read(read_call, read, offset=0)
        _publish(log, read_call, body=payload)
        assert _result(state, ticket)["completed"][0] == "consumed"

        racing_op = _terminal(state, "agy-watch-shutdown", answer=None)
        racing_call = AuditCall(log, 3, "dispatch", {}, {"name": "antigravity-client"}, {}, monotonic_ns(), 0)
        racing_response = broker.decorate(racing_call, asdict(racing_op))
        _publish(log, racing_call, body=racing_response)
        racing_receipt = racing_response["notification"]
        racing_command = shlex.split(racing_receipt["host_action"]["arguments"]["CommandLine"])
        racing_secret = racing_command[racing_command.index("--ticket") + 1]
        rows = modeb_watch._rows

        def shutdown_after_read(*args):
            found = rows(*args)
            if found[1]:
                broker.close_watch_origin()
            return found

        monkeypatch.setattr(modeb_watch, "_rows", shutdown_after_read)
        out = BytesIO()
        assert run_ticket(state.root, racing_secret, out, environ=watch_env) == 0
        assert json.loads(out.getvalue())["state"] == "watch_origin_closed"
        assert _result(state, racing_receipt["ticket"])["completed"][:2] == ("pending", None)
    finally:
        broker.stop()
    assert modeb_watch._bind(state, ticket, ticket_secret.partition(".")[2], watch_env) is None


@pytest.mark.parametrize("prebound,native_owner", [(False, True), (True, True), (True, False)])
def test_agy_serve_binds_ticket_and_wakes_only_that_session(state, monkeypatch, prebound, native_owner):
    from chancery.hosts import agy, modeb_watch
    from chancery.hosts.modeb_watch import run_ticket

    session = "modeb-real-acceptance-conv-1"
    if prebound:
        monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", session)
    else:
        monkeypatch.delenv("ANTIGRAVITY_CONVERSATION_ID", raising=False)
    monkeypatch.setattr(agy, "native_owner", lambda: {"pid": 1, "stamp": "fixture"} if native_owner else None)
    with _mcp(state, None, client="antigravity-client",
              settings={"caller_family": "agy", "state_dir": str(state.root)}) as (mcp, _):
        reply, _ = mcp.call("dispatch", {"provider": "kimi", "workspace": ".", "instruction": "test wake",
                                         "request_key": "agy-configured-watch"})
        op = Ref(reply["task_id"], reply["operation_id"], None, reply["provider"])
        ref = _finish(state, op, "agy-configured-watch", answer=None)
        receipt = reply["notification"]
        assert (receipt["mode"], receipt["state"], receipt["bound"], receipt["can_end_turn"]) == (
            "event_wake", "active" if prebound else "pending_binding", prebound, False)
        ticket = receipt["ticket"]
        command = shlex.split(receipt["host_action"]["arguments"]["CommandLine"])
        watch_ticket = command[command.index("--ticket") + 1]
        base, _, claim = watch_ticket.partition(".")
        assert base == ticket and bool(claim) is not prebound
        binding = {"ANTIGRAVITY_CONVERSATION_ID": session}
        assert modeb_watch._bind(state, ticket, "", {"ANTIGRAVITY_CONVERSATION_ID": "other-conversation"}) is None
        assert modeb_watch._bind(state, ticket, claim, {}) is None
        output = BytesIO()
        assert run_ticket(state.root, watch_ticket, output, environ=binding) == 0
        wake = json.loads(output.getvalue())
        phase, _, notice = _result(state, ticket)["completed"]
        assert phase == "host_received"
        read_id = wake["read"]["arguments"]["notification_id"]
        assert read_id.partition(".")[0] == notice
        payload, _ = mcp.call("wait", {"notification_id": read_id})
        assert payload["operation_id"] == ref.operation_id
        _until(lambda: _result(state, ticket)["completed"][0] == "consumed")
    assert modeb_watch._bind(state, ticket, claim, binding) is None
