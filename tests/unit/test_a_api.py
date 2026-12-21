from contextlib import closing, contextmanager
from fcntl import F_DUPFD, fcntl
import hashlib
import importlib
import io
import json
import os
from pathlib import Path
import select
import sys
from threading import Event, Thread, current_thread
import time

import pytest

import chancery
from chancery.api import audit, stdio
from chancery.api.audit import PUBLISH_BATCH_SIZE
from chancery.state.modeb_audit import AuditCall, ModeBAuditLog as AuditLog
from chancery.api.schema import TOOLS, validate
from chancery.api.source import SourceIdentity
from chancery.api.stdio import FRAME_LIMIT, Server, read_frames
from chancery.common import ToolError, dumps
from chancery.state.generation import open_state as State
from chancery.wakeup import WakePipe
from tests.fixtures.modeb_tasks import recorded_task
from dataclasses import asdict
from chancery.state.modeb_audit import needs_persistence


def test_tools_discovery_preserves_each_published_tool_and_its_parameters():
    spec = Path(__file__).resolve().parents[1] / "fixtures/tools.json"
    published = json.loads(spec.read_text(encoding="utf-8"))["result"]["tools"]
    current = {tool["name"]: tool for tool in TOOLS}
    for tool in published:
        name = tool["name"]
        schema = tool["inputSchema"]
        actual = current[name]["inputSchema"]
        assert actual["type"] == schema["type"], name
        assert set(actual.get("required", ())) == set(schema.get("required", ())), name
        for field, property_schema in schema["properties"].items():
            updated = actual["properties"][field]
            for key, value in property_schema.items():
                if field == "provider" and key == "enum":
                    expected = {*value, "codex", "agy", "grok", *(["auto"] if name == "dispatch" else ())}
                    assert set(updated[key]) == expected, name
                elif field == "section" and key == "enum":
                    assert set(value) <= set(updated[key]), name
                else:
                    assert updated[key] == value, (name, field, key)
        for annotation, value in tool.get("annotations", {}).items():
            assert current[name]["annotations"][annotation] == value, name


def test_frame_limit_includes_linefeed_and_only_discards_its_own_line():
    exact = b" " * (FRAME_LIMIT - 1) + b"\n"
    too_long = b" " + exact
    stream = io.BytesIO(too_long + exact + b'{"valid":true}\n' + b"partial")
    assert [frame for frame, _ in read_frames(stream.read)] == [
        None, exact, b'{"valid":true}\n', None,
    ]


def test_provider_specific_field_precedes_value_and_workspace_checks():
    base = {"provider": "kimi", "workspace": "missing", "instruction": "test", "request_key": "1"}
    with pytest.raises(ToolError) as wrong_provider:
        validate("dispatch", {**base, "provider": "typo", "constraints": False})
    assert wrong_provider.value.code == "invalid_params"
    with pytest.raises(ToolError) as unsupported:
        validate("dispatch", {**base, "constraints": False})
    assert unsupported.value.code == "unsupported_provider"
    with pytest.raises(ToolError) as unknown_field:
        validate("dispatch", {**base, "constraints": False, "other": 1})
    assert unknown_field.value.details["field"] == "other"


def test_source_identity_captures_loaded_bytes_before_the_file_changes(tmp_path, monkeypatch):
    name = "chancery.identity_fixture"
    path = tmp_path / "identity_fixture.py"
    source = b"VALUE = 'at load'\n"
    path.write_bytes(source)
    monkeypatch.setattr(chancery, "__path__", [*chancery.__path__, str(tmp_path)])
    identity = SourceIdentity()
    identity.start()
    try:
        module = importlib.import_module(name)
        path.write_bytes(b"VALUE = 'after load'\n")
        row = next(row for row in identity.evidence()["modules"] if row["module"] == name)
        assert module.VALUE == "at load"
        assert row["capture_kind"] == "loaded_source_bytes"
        assert row["sha256"] == hashlib.sha256(source).hexdigest()
    finally:
        identity.close()
        sys.modules.pop(name, None)
        if hasattr(chancery, "identity_fixture"):
            del chancery.identity_fixture


def _wait_for(observe, predicate):
    deadline = time.monotonic() + 2
    while not predicate(value := observe()):
        assert time.monotonic() < deadline, value
        time.sleep(0.005)
    return value


def _initialize(client_out, client_in):
    os.write(client_out, b'{"jsonrpc":"2.0","id":"init","method":"initialize","params":{}}\n')
    assert _reply_ids(client_in, 1) == ["init"]


def _tool(request_id, tool, **arguments):
    return (dumps({"jsonrpc": "2.0", "id": request_id, "method": "tools/call",
                   "params": {"name": tool, "arguments": arguments}}) + "\n").encode()


def _replies(fd, count):
    buffered = b""
    replies = []
    deadline = time.monotonic() + 3
    while len(replies) < count:
        assert select.select([fd], [], [], max(0, deadline - time.monotonic()))[0]
        chunk = os.read(fd, 65536)
        assert chunk
        buffered += chunk
        lines = buffered.split(b"\n")
        buffered = lines.pop()
        replies.extend(json.loads(line) for line in lines)
    return replies


def _reply_ids(fd, count):
    return [reply["id"] for reply in _replies(fd, count)]


class OfflineTasks:
    def __init__(self, state):
        self.state = state
        self.ref = recorded_task(state, "original")
        self.waiting = Event()
        self.stop = Event()
        self.controlled = Event()

    def call(self, tool, args, audit):
        needs_persistence(audit, "host_proof")
        if tool == "result":
            return {"text": "测" * 700_000}
        if tool == "wait":
            self.waiting.set()
            assert self.stop.wait(4)
            return {"observation_stopped": True}
        assert tool == "cancel"
        with self.state.write() as db:
            audit.admit(db, **asdict(self.ref), action_id="cancel")
        self.controlled.set()
        return {**asdict(self.ref), "action_id": "cancel"}

    def stop_observing(self):
        self.stop.set()

    def close(self):
        self.stop.set()


def test_stdio_protocol_handles_descriptors_above_fd_setsize(tmp_path):
    state = State(tmp_path / "test-state")
    server = Server(state, OfflineTasks(state), {}, SourceIdentity())
    read, client_out = os.pipe()
    client_in, write = os.pipe()
    stdin = fcntl(read, F_DUPFD, 1024)
    stdout = fcntl(write, F_DUPFD, 1024)
    os.close(read)
    os.close(write)
    run = Thread(target=server.run, args=(stdin, stdout), daemon=True)
    run.start()
    try:
        _initialize(client_out, client_in)
        os.write(client_out, b'{"jsonrpc":"2.0","id":8,"method":"ping"}\n')
        assert _reply_ids(client_in, 1) == [8]
    finally:
        os.close(client_out)
        run.join(6)
        for fd in (client_in, stdin, stdout):
            os.close(fd)
        state.close()
    assert not run.is_alive()


def test_stdio_second_wake_pipe_failure_closes_the_first(tmp_path, monkeypatch):
    pipe = WakePipe()
    def fail():
        raise OSError("second wake pipe unavailable")

    factories = iter((lambda: pipe, fail))
    monkeypatch.setattr(stdio, "WakePipe", lambda: next(factories)())
    with closing(State(tmp_path / "test-state")) as state, open(os.devnull, "wb") as sink:
        server = Server(state, OfflineTasks(state), {}, SourceIdentity())
        with pytest.raises(OSError, match="second wake pipe"):
            server.run(sink.fileno(), sink.fileno())
        assert pipe._closed


def test_control_admission_proceeds_while_wait_and_stdout_are_blocked(tmp_path):
    state = State(tmp_path / "test-state")
    tasks = OfflineTasks(state)
    server = Server(state, tasks, {}, SourceIdentity())
    stdin, client_out = os.pipe()
    client_in, stdout = os.pipe()
    run = Thread(target=server.run, args=(stdin, stdout), daemon=True)
    run.start()
    try:
        _initialize(client_out, client_in)
        os.write(client_out, _tool("wait", "wait", task_id="task"))
        assert tasks.waiting.wait(2)
        os.write(client_out, _tool("result", "result", task_id="task"))
        assert select.select([client_in], [], [], 2)[0]
        os.write(client_out, _tool("cancel", "cancel", task_id="task"))
        assert tasks.controlled.wait(2)
        with state.read() as db:
            intent = db.execute("SELECT published_seq, output_json, class FROM call_audit WHERE tool='cancel'").fetchone()
            assert intent["published_seq"] is None
            assert intent["class"] == "mutation" and json.loads(intent["output_json"]) == {}
        tasks.stop.set()
        replies = _reply_ids(client_in, 3)
        assert replies[0] == "result" and set(replies[1:]) == {"wait", "cancel"}
        page = _wait_for(lambda: server.audit.page(None, None, 10), lambda page: len(page["records"]) == 3)
        assert [record["jsonrpc_id"] for record in reversed(page["records"])] == replies
        assert all(record["output"]["flushed"] for record in page["records"])
    finally:
        tasks.stop.set()
        os.close(client_out)
        run.join(6)
        for fd in (client_in, stdin, stdout):
            os.close(fd)
        state.close()
    assert not run.is_alive()


@pytest.mark.parametrize("periodic", [True, False], ids=["periodic", "before-next-tick"])
def test_slow_stdout_is_sampled_outside_the_tool_handler(tmp_path, periodic):
    state = State(tmp_path / "test-state")
    tasks = OfflineTasks(state)
    server = Server(state, tasks, {}, SourceIdentity())
    if not periodic:
        server._sampler = Thread(target=server._stop.wait, daemon=True)
    stdin, client_out = os.pipe()
    client_in, stdout = os.pipe()
    run = Thread(target=server.run, args=(stdin, stdout), daemon=True)
    run.start()

    def sampled():
        with server._progress_lock:
            return any(call.sampled("stdout") for call in server._progress)

    try:
        os.write(client_out, _tool("blocked", "result", task_id="task"))
        assert select.select([client_in], [], [], 2)[0]
        if periodic:
            _wait_for(sampled, bool)
        else:
            time.sleep(1.05)
        assert _reply_ids(client_in, 1) == ["blocked"]
        audit = _wait_for(lambda: server.audit.page(None, None, 10), lambda page: page["records"])
        [record] = audit["records"]
        assert record["output"]["flushed"]
        assert record["timing"]["stdout_ms"] >= 1000
        assert any(frame["function"] == "_write" for stack in record["timing"]["slow_stacks"]["stdout"]
                   for frame in stack)
    finally:
        os.close(client_out)
        run.join(6)
        for fd in (client_in, stdin, stdout):
            os.close(fd)
        state.close()
    assert not run.is_alive()


def test_recovered_audit_error_preserves_published_sequence_and_original_identity(tmp_path):
    state = State(tmp_path / "test-state")
    log = AuditLog(state)
    log.start()
    try:
        ref = recorded_task(state, "original")

        def publish(rpc, action):
            call = AuditCall(log, rpc, "cancel", {"provider": "kimi"}, {}, {}, time.monotonic_ns(), 0)
            with state.write() as db:
                call.admit(db, **asdict(ref), action_id=action)
            call.written("flushed", 100, 100)
            return call

        one = publish(0, "one")
        publish("0", "two")
        page = _wait_for(lambda: log.page("kimi", None, 1), lambda item: item["next_cursor"] is not None)
        frozen, cursor = page["through_seq"], page["next_cursor"]
        publish("later", "three")

        one.bind(turn_id=ref.turn_id)
        one.record_error("writeback", "audit_unavailable", "record write failed after delivery")
        error = _wait_for(lambda: one.errors(ref.operation_id), bool)[0]
        assert error["audit_errors"][0]["stage"] == "writeback"
        old = _wait_for(lambda: log.page("kimi", cursor, 1),
                        lambda item: item["records"][0]["turn_id"] == ref.turn_id)
        assert old["through_seq"] == frozen
        assert old["records"][0]["jsonrpc_id"] == 0 and type(old["records"][0]["jsonrpc_id"]) is int
        assert old["records"][0]["output"]["flushed"]
        latest = log.page("kimi", None, 1)["records"][0]
        assert old["latest_audit_failure"]["invocation_id"] == latest["invocation_id"]
        assert latest["identity"]["lineage"]["invocation_id"] == one.invocation_id
        assert latest["output"]["action_id"] == "one"
        with pytest.raises(ToolError) as mismatched:
            log.page("dsh", cursor, 1)
        assert mismatched.value.code == "invalid_cursor"
    finally:
        log.close(1)
        state.close()


def test_idle_audit_worker_wakes_and_drains_on_close(tmp_path, monkeypatch):
    state = State(tmp_path / "test-state")
    log = AuditLog(state)
    idle = Event()
    wait = log._lock.wait

    def observe_wait(timeout=None):
        if timeout is None and current_thread() is log._worker:
            idle.set()
        return wait(timeout)

    def written(rpc):
        call = AuditCall(log, rpc, "status", {}, {}, {}, time.monotonic_ns(), 0)
        needs_persistence(call, "host_proof")
        call.written("flushed", 128, 128)
        return call

    monkeypatch.setattr(log._lock, "wait", observe_wait)
    log.start()
    try:
        assert idle.wait(2)
        first = written("first")
        published = _wait_for(lambda: log.page(None, None, 10)["records"], bool)
        original_seq = published[0]["published_seq"]
        first.record_error("late_evidence", "audit_unavailable", "Recovered after a failed write")
        _wait_for(lambda: log.page(None, None, 10)["latest_audit_failure"], bool)
        first.bind(turn_id="late-turn")
        written("queued")
        log.close(2)

        assert not log._worker.is_alive()
        queued, diagnostic, original = log.page(None, None, 10)["records"]
        assert queued["jsonrpc_id"] == "queued" and queued["output"]["flushed"]
        assert original["published_seq"] == original_seq and original["turn_id"] is None
        assert diagnostic["output"]["stage"] == "late_evidence"
        assert diagnostic["identity"]["lineage"]["invocation_id"] == first.invocation_id
    finally:
        log.close(1)
        state.close()


def test_queued_audit_replies_commit_in_bounded_fifo_batches(tmp_path, monkeypatch):
    state = State(tmp_path / "test-state")
    log = AuditLog(state)
    before_commit, release = Event(), Event()
    sizes = []
    write = state.write

    @contextmanager
    def hold_first_commit(**options):
        with write(**options) as tx:
            db = tx._db
            assert db.execute("PRAGMA synchronous").fetchone()[0] == 2  # FULL
            published = "SELECT count(*) FROM call_audit WHERE published_seq IS NOT NULL"
            changes = db.execute(published).fetchone()[0]
            yield tx
            sizes.append(db.execute(published).fetchone()[0] - changes)
            if len(sizes) == 1:
                before_commit.set()
                assert release.wait(3)

    monkeypatch.setattr(state, "write", hold_first_commit)
    total = PUBLISH_BATCH_SIZE + 2
    for rpc in range(total):
        call = AuditCall(log, rpc, "status", {}, {}, {}, time.monotonic_ns(), 0)
        assert log.reserve(call, "query")
        needs_persistence(call, "host_proof")
        call.written("flushed", 128, 128)

    log.start()
    try:
        assert before_commit.wait(2)
        assert log.snapshot()["capacity"]["query"]["count"] == total
        assert log.page(None, None, total)["records"] == []

        release.set()
        log.close(2)
        assert not log._worker.is_alive()
        assert log.snapshot()["capacity"]["query"]["count"] == 0
        assert sizes == [PUBLISH_BATCH_SIZE, 2]
        records = log.page(None, None, total)["records"]
        assert [(row["jsonrpc_id"], row["published_seq"], row["output"]["flushed"]) for row in records] == [
            (rpc, rpc + 1, True) for rpc in reversed(range(total))
        ]
    finally:
        release.set()
        log.close(2)
        state.close()


def test_last_read_waits_for_audit_while_ingress_can_reject_at_capacity(tmp_path, monkeypatch):
    monkeypatch.setitem(audit.AUDIT_LIMITS, "query", 2)
    monkeypatch.setattr(audit, "FULL_READ_GRACE_SECONDS", 3)
    state = State(tmp_path / "test-state")
    log = AuditLog(state)
    first, last, extra = [AuditCall(log, rpc, "status", {}, {}, {}, time.monotonic_ns(), 0) for rpc in range(3)]
    assert log.reserve(first, "query")
    assert log.reserve(last, "query")
    waiting, ready = Event(), Event()
    wait = log._lock.wait

    def run_read():
        log.pace_full_read(last, "query")
        ready.set()

    def observe_wait(timeout=None):
        if current_thread() is reader:
            waiting.set()
        return wait(timeout)

    reader = Thread(target=run_read)
    monkeypatch.setattr(log._lock, "wait", observe_wait)
    log.start()
    reader.start()
    try:
        assert waiting.wait(2)
        assert not ready.is_set()
        assert not log.reserve(extra, "query")
        first.written("flushed", 128, 128)
        assert ready.wait(2)
        assert log.reserve(extra, "query")
        last.written("flushed", 128, 128)
        extra.written("flushed", 128, 128)
    finally:
        log.close(2)
        reader.join(2)
        state.close()


def test_full_read_grace_budget_starts_at_reservation(monkeypatch):
    monkeypatch.setitem(audit.AUDIT_LIMITS, "query", 1)
    log = AuditLog(None)
    call = AuditCall(log, 1, "status", {}, {}, {}, 0, 0)
    now = 10
    budget = audit.FULL_READ_GRACE_SECONDS
    monkeypatch.setattr(audit.time, "monotonic", lambda: now)
    assert log.reserve(call, "query")
    waits = []
    monkeypatch.setattr(log._lock, "wait_for", lambda predicate, timeout: waits.append(timeout))

    now += budget * 0.75
    log.pace_full_read(call, "query")
    now += budget
    log.pace_full_read(call, "query")

    assert waits == [pytest.approx(budget * 0.25), 0]


def test_full_read_grace_keeps_other_lanes_responsive_and_ends_on_eof(tmp_path, monkeypatch):
    monkeypatch.setattr(audit, "FULL_READ_GRACE_SECONDS", 10)
    state = State(tmp_path / "test-state")

    class Tasks(OfflineTasks):
        def call(self, tool, args, audit_call):
            needs_persistence(audit_call, "host_proof")
            if tool == "status":
                return {"task_id": args["task_id"]}
            if tool == "result":
                return {"text": "ready"}
            if tool == "wait":
                return {"wait_timed_out": False}
            return super().call(tool, args, audit_call)

    tasks = Tasks(state)
    server = Server(state, tasks, {}, SourceIdentity())
    publishing, release, pacing = Event(), Event(), Event()
    publish = server.audit._publish_ready
    wait = server.audit._lock.wait

    def pause_first_publish(call):
        if call.rpc_id == 0:
            publishing.set()
            assert release.wait(6)
        publish(call)

    def observe_wait(timeout=None):
        if current_thread().name.startswith("mcp-query-"):
            pacing.set()
        return wait(timeout)

    monkeypatch.setattr(server.audit, "_publish_ready", pause_first_publish)
    monkeypatch.setattr(server.audit._lock, "wait", observe_wait)
    stdin, client_out = os.pipe()
    client_in, stdout = os.pipe()
    run = Thread(target=server.run, args=(stdin, stdout), daemon=True)
    run.start()
    try:
        _initialize(client_out, client_in)
        limit = audit.AUDIT_LIMITS["query"]
        for rpc in range(limit - 1):
            os.write(client_out, _tool(rpc, "status", task_id="task"))
            assert _reply_ids(client_in, 1) == [rpc]
            if rpc == 0:
                assert publishing.wait(2)
        last = limit - 1
        os.write(client_out, _tool(last, "status", task_id="task"))
        assert pacing.wait(2)

        ping = b'{"jsonrpc":"2.0","id":"ping","method":"ping"}\n'
        os.write(client_out, _tool("extra", "status", task_id="task") + ping
                 + _tool("page", "result", task_id="task") + _tool("control", "cancel", task_id="task")
                 + _tool("wait", "wait", task_id="task", seconds=1))
        replies = _replies(client_in, 5)
        by_id = {reply["id"]: reply["result"] for reply in replies}
        assert set(by_id) == {"extra", "ping", "page", "control", "wait"}
        assert by_id["extra"]["isError"]
        failure = json.loads(by_id["extra"]["content"][0]["text"])
        assert (failure["code"], failure["reason"], failure["lane"], failure["this_call_may_have_sent"]) == (
            "server_busy", "audit_backpressure", "query", False,
        )
        assert all(not by_id[name]["isError"] for name in ("page", "control", "wait"))
        assert tasks.controlled.is_set()
        assert server.audit.snapshot()["capacity"]["query"]["count"] == limit == 64

        # The publisher is still paused. EOF ends the read grace so the
        # accepted call can finish before the server drains its audits.
        os.close(client_out)
        client_out = None
        assert _reply_ids(client_in, 1) == [last]
        release.set()
        run.join(6)
        assert not run.is_alive()
        expected = list(range(last)) + [r["id"] for r in replies if r["id"] != "ping"] + [last]
        records = server.audit.page(None, None, 100)["records"]
        assert [record["jsonrpc_id"] for record in reversed(records)] == expected
        assert all(record["output"]["flushed"] for record in records)
    finally:
        release.set()
        if client_out is not None:
            os.close(client_out)
        run.join(6)
        for fd in (client_in, stdin, stdout):
            os.close(fd)
        state.close()


def test_close_commits_late_audit_evidence_at_idle_boundary(tmp_path, monkeypatch):
    state = State(tmp_path / "test-state")
    log = AuditLog(state)
    call = AuditCall(log, "published", "status", {}, {}, {}, time.monotonic_ns(), 0)
    waiting, release = Event(), Event()
    take_ready = log._take_ready

    def wait_at_boundary(retry_after):
        if call._published:
            waiting.set()
            assert release.wait(4)
        return take_ready(retry_after)

    monkeypatch.setattr(log, "_take_ready", wait_at_boundary)
    closer = Thread(target=log.close, args=(2,))
    log.start()
    try:
        needs_persistence(call, "host_proof")
        call.written("flushed", 128, 128)
        assert waiting.wait(2)
        call.bind(turn_id="late-turn")
        call.record_error("late_evidence", "audit_unavailable", None)
        [before] = log.page(None, None, 10)["records"]
        assert before["turn_id"] is None

        closer.start()
        assert log._stop.wait(2)
        release.set()
        closer.join(3)
        assert not closer.is_alive() and not log._worker.is_alive()
        diagnostic, after = log.page(None, None, 10)["records"]
        assert (after["invocation_id"], after["published_seq"]) == (call.invocation_id, before["published_seq"])
        assert after["turn_id"] is None and after["output"]["flushed"]
        assert diagnostic["turn_id"] == "late-turn"
        assert diagnostic["identity"]["lineage"]["invocation_id"] == call.invocation_id
    finally:
        release.set()
        log.close(2)
        state.close()


def test_audit_page_omits_only_null_input_reference(tmp_path):
    from chancery.state.modeb_store import AuditCall as StoredCall
    with State(tmp_path / "test-state") as state:
        with state.write() as tx:
            for name, digest in [("unset", None), ("set", "1" * 64)]:
                tx.insert_call_audit(StoredCall(name, "fixture", "info", input_sha=digest))
                tx.publish_call_audit(name, {"v": 1, "flushed": True})
        populated, empty = AuditLog(state).page(None, None, 10)["records"]
        assert populated["invocation_id"] == "set" and populated["input_sha256"] == "1" * 64
        assert empty["invocation_id"] == "unset" and empty["input_sha256"] is None


def test_late_audit_write_failure_is_observable_without_blocking_other_publications(tmp_path, monkeypatch):
    state = State(tmp_path / "test-state")
    log = AuditLog(state)
    ref = recorded_task(state, "original")
    publish = log._write_publication
    failed = Event()

    def fail_cancel(tx, call, publication):
        if call.tool == "cancel" and not failed.is_set():
            raise OSError("audit publication unavailable")
        return publish(tx, call, publication)

    monkeypatch.setattr(log, "_write_publication", fail_cancel)
    log.start()
    try:
        sent = AuditCall(log, "cancel", "cancel", {}, {}, {}, time.monotonic_ns(), 0)
        with state.write() as tx:
            sent.admit(tx, **asdict(ref), action_id="cancel")
        sent.body({"delivery": {"phase": "sent", "write_status": "written"}}, False)
        sent.written("flushed", 256, 256)
        failure = _wait_for(lambda: sent.errors(ref.operation_id), bool)[0]
        assert failure["audit_errors"][0]["stage"] == "publish" and failure["pending"]
        read = AuditCall(log, "read", "info", {"provider": "kimi"}, {}, {}, time.monotonic_ns(), 0)
        needs_persistence(read, "host_proof")
        read.written("flushed", 95, 95)
        page = _wait_for(lambda: log.page("kimi", None, 10), lambda item: len(item["records"]) == 1)
        assert page["records"][0]["invocation_id"] == read.invocation_id
        assert page["latest_audit_failure"]["invocation_id"] == sent.invocation_id
        failed.set()
        recovered = _wait_for(lambda: log.page("kimi", None, 10), lambda item: len(item["records"]) == 2)
        newest = recovered["records"][0]
        assert newest["invocation_id"] == sent.invocation_id
        assert newest["published_seq"] > page["through_seq"]
        assert newest["output"]["action_id"] == "cancel"
        assert newest["output"]["code"] == "audit_unavailable"
        assert newest["output"]["flushed"]
    finally:
        failed.set()
        log.close(1)
        state.close()
