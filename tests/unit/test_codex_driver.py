"""Codex app-server tests with a Python stdio peer and temporary state."""

from contextlib import contextmanager
import json
from pathlib import Path
import subprocess
import sys
from time import monotonic

import pytest

from chancery.native.codex import CodexError, provider_status
from chancery.tasks.codex import CodexBinding, CodexDriver
from tests.contract.mcp_cases import eventually


PEER = r'''
import json
import os
from pathlib import Path
import sys

if sys.argv[1:] == ["--version"]:
    if os.environ.get("CHANCERY_CODEX_TEST_MODE") == "version-timeout":
        import signal
        signal.pause()
    print("codex-cli 8.4.2-test")
    raise SystemExit(0)
assert sys.argv[1:] == ["app-server", "--listen", "stdio://"]
mode = os.environ["CHANCERY_CODEX_TEST_MODE"]
wire = Path("wire.jsonl")
thread_id = "native-thread"
turns = {}
items = {}
active = None
asked = False
selected_model, selected_effort = "native-default", "high"


def send(frame):
    print(json.dumps(frame), flush=True)


def result(ident, value):
    send({"id": ident, "result": value})


def notify(method, params):
    if method == "item/started":
        params = {"startedAtMs": 10000, **params}
    elif method == "item/completed":
        params = {"completedAtMs": 20000, **params}
    send({"method": method, "params": {"threadId": thread_id, **params}})


def native_turn(ident, status, started=10, completed=None):
    return {"id": ident, "status": status, "items": [], "itemsView": "notLoaded",
            "startedAt": started, "completedAt": completed, "error": None}


def item(kind, ident, **props):
    required = {"userMessage": {"content": []}, "fileChange": {"status": "inProgress"}}
    return {"type": kind, "id": ident, **required.get(kind, {}), **props}


def thread(status):
    return {"id": thread_id, "status": {"type": status}, "historyMode": "paginated", "cliVersion": "8.4.2-test",
            "cwd": str(Path.cwd()), "model": "native-default", "modelProvider": "openai",
            "reasoningEffort": "high", "source": "vscode", "sessionId": "offline-session", "preview": "",
            "ephemeral": False, "projectId": None, "createdAt": 1, "updatedAt": 2, "turns": []}


def configuration(model="native-default"):
    return {"model": model, "modelProvider": "openai", "cwd": str(Path.cwd()),
            "approvalPolicy": "on-request", "approvalsReviewer": "user"}


def thread_reply(status):
    reply = {"thread": thread(status), **configuration(), "reasoningEffort": "high",
             "sandbox": {"type": "readOnly"}}
    if mode.startswith("network-"):
        reply.update(approvalPolicy="never", sandbox={"type": "workspaceWrite"})
        if mode != "network-missing":
            reply["sandbox"]["networkAccess"] = mode == "network-ok"
    return reply


def finish(ident, status):
    global active
    if status == "completed":
        progress = item("agentMessage", "progress", phase="commentary", text="progress")
        partial = item("agentMessage", "partial", phase="partial_answer", text="partial")
        final = item("agentMessage", "answer", phase="final_answer", text=f"正文 {ident}")
        for entry in (progress, partial, final):
            text = entry["text"] if mode != "body-conflict" or entry is not final else "divergent"
            notify("item/agentMessage/delta", {"turnId": ident, "itemId": entry["id"], "delta": text})
            notify("item/completed", {"turnId": ident, "item": entry})
        items[ident].extend([final] if mode == "history-only-final" else [progress, partial, final])
    turns[ident] = native_turn(ident, status, completed=20)
    notify("thread/status/changed", {"status": {"type": "idle"}})
    notify("turn/completed", {"turn": {**turns[ident], "itemsView": "summary", "items": items[ident][-1:]}})
    active = None


def request(ident, method, **params):
    send({"id": ident, "method": method, "params": {"threadId": thread_id, "turnId": active, **params}})


def callbacks():
    request(0, "item/commandExecution/requestApproval", itemId="command", command="echo marker", cwd=str(Path.cwd()),
            availableDecisions=["accept", {"acceptWithExecpolicyAmendment": {"execpolicy_amendment": ["echo"]}}, "cancel"])
    request("0", "item/commandExecution/requestApproval", itemId="command", approvalId="stdin", command="echo stdin",
            availableDecisions=["accept", "cancel"])
    notify("item/started", {"turnId": active, "item": item("fileChange", "patch", changes=[
        {"path": "probe.txt", "kind": {"type": "add"}, "diff": "marker"}
    ])})
    request(5, "item/fileChange/requestApproval", itemId="patch", grantRoot=None, reason=None)
    request(6, "item/permissions/requestApproval", itemId="permission", cwd=str(Path.cwd()),
            permissions={"network": None, "fileSystem": {"write": ["probe.txt", "second.txt"]}})
    request(7, "mcpServer/elicitation/request", serverName="local-fixture", mode="form",
            requestedSchema={"type": "object", "properties": {"pick": {"type": "string", "enum": ["a", "b"]}},
                             "required": ["pick"]})
    request(8, "item/tool/requestUserInput", itemId="ask", isBlocking=False,
            questions=[{"id": "secret", "header": "Secret", "question": "Secret answer",
                        "isSecret": True, "isOther": True, "options": None}])
    request(9, "mcpServer/elicitation/request", mode="url", url="private-url", serverName="fixture")
    request(9, "mcpServer/elicitation/request", mode="url", url="private-url", serverName="fixture")
    request(10, "account/chatgptAuthTokens/refresh", activeCredential="private-token")
    if mode == "unbound":
        send({"id": 12, "method": "mcpServer/elicitation/request", "params": {
            "threadId": thread_id, "serverName": "fixture", "mode": "form",
            "requestedSchema": {"type": "object", "properties": {}},
        }})


def historical():
    turns["recovered"] = native_turn("recovered", "interrupted", completed=None)
    items["recovered"] = [item("userMessage", "recovered-user", clientId="client-recovered")]


for line in sys.stdin:
    f = json.loads(line)
    with wire.open("a") as stream:
        stream.write(json.dumps(f) + "\n")
    ident = f.get("id")
    m, p = f.get("method"), f.get("params", {})
    if m == "initialize":
        if mode == "incompatible":
            send({"id": ident, "error": {"code": -32600, "message": "experimentalApi unsupported"}})
        else:
            result(ident, {"userAgent": "agent-chancery/8.4.2-test fixture", "codexHome": os.environ.get("CODEX_HOME"),
                           "platformFamily": "unix", "platformOs": "fixture"})
    elif m == "initialized":
        pass
    elif m == "thread/start":
        notify("thread/started", {"thread": thread("idle")})
        result(ident, thread_reply("idle"))
    elif m == "thread/resume":
        historical()
        if mode == "conflict":
            send({"id": ident, "error": {"code": -32600, "message": "that thread already has an active writer"}})
        else:
            result(ident, thread_reply("idle"))
        if mode in ("reattach", "read-only"):
            request(0, "item/commandExecution/requestApproval", turnId="recovered", itemId="command",
                    command="echo marker", availableDecisions=["accept"])
    elif m == "thread/read":
        historical()
        state = thread("idle" if mode == "partial-settings" else "notLoaded")
        state.update(model=selected_model, reasoningEffort=selected_effort)
        result(ident, {"thread": state})
        if mode == "read-only":
            request(9, "mcpServer/elicitation/request", mode="url", serverName="fixture")
    elif m == "thread/settings/update" and mode == "partial-settings":
        selected_model = p["model"]
        result(ident, {})
    elif m == "turn/start":
        active = f"turn-{len(turns) + 1}"
        turns[active] = native_turn(active, "inProgress")
        wanted = p["clientUserMessageId"]
        items[active] = [item("userMessage", "user", clientId="different" if mode == "missing" else wanted)]
        if mode == "ambiguous":
            items[active].append(item("userMessage", "user-2", clientId=wanted))
        if "model" in p or "effort" in p:
            model = p.get("model", "native-default")
            notify("thread/settings/updated", {"threadSettings": {
                **configuration(model), "effort": p.get("effort"), "sandboxPolicy": {"type": "readOnly"},
                "collaborationMode": {"mode": "default", "settings": {"model": model}},
            }})
        notify("turn/started", {"turn": native_turn("wrong-turn", "inProgress")})
        notify("turn/started", {"turn": turns[active]})
        if mode == "progress-updates":
            notify("turn/plan/updated", {"threadId": "wrong-thread", "turnId": active,
                    "plan": [{"step": "wrong-thread plan", "status": "pending"}]})
            notify("turn/plan/updated", {"turnId": "wrong-turn", "plan": [
                {"step": "wrong-turn plan", "status": "pending"},
            ]})
            notify("turn/plan/updated", {"turnId": active, "explanation": "private explanation", "plan": [
                {"step": "Set up\ntest", "status": "completed"},
                {"step": "Verify  changes", "status": "inProgress"},
                {"step": "token=private", "status": "pending"},
                {"step": "unknown status", "status": "other"},
            ]})
            notify("turn/diff/updated", {"turnId": active, "diff":
                "diff --git a/space name b/space name\n+diff --git a/not-a-file b/not-a-file\n"
                "diff --git a/old-private-file b/new-private-file\n+private contents\n"})
        if mode not in ("missing", "ambiguous", "lost-ack", "lost-ack-finishes-during-history"):
            result(ident, {"turn": turns[active]})
        if mode == "progress-updates":
            notify("item/commandExecution/outputDelta", {"turnId": active, "delta": "private stdout"})
            notify("turn/diff/updated", {"turnId": active, "diff": "unsupported diff"})
            notify("turn/diff/updated", {"turnId": active, "diff": ""})
        text = p["input"][0]["text"]
        if text == "callbacks":
            callbacks()
        elif text != "waiting" and mode != "lost-ack-finishes-during-history":
            completed = active
            finish(active, "completed")
            if mode == "progress-updates":
                notify("turn/plan/updated", {"turnId": completed, "plan": []})
    elif m == "thread/turns/list":
        if mode in ("lost-ack", "missing", "ambiguous") and "cursor" not in p:
            result(ident, {"data": [], "nextCursor": "turn-page"})
        else:
            result(ident, {"data": list(reversed(list(turns.values()))), "nextCursor": None})
    elif m == "thread/items/list":
        turn = p["turnId"]
        rows = [{"turnId": turn, "item": entry} for entry in items[turn]]
        if "cursor" not in p:
            result(ident, {"data": rows[:1], "nextCursor": "item-page"})
        else:
            if mode == "lost-ack-finishes-during-history" and turns[turn]["status"] == "inProgress":
                finish(turn, "completed")
            result(ident, {"data": rows[1:], "nextCursor": None})
    elif m == "turn/interrupt":
        result(ident, {})
        if active is not None:
            finish(active, "interrupted")
    elif m is None and ident is not None:
        notify("serverRequest/resolved", {"requestId": ident})
'''


class Session:
    def __init__(self, workspace, binary, *, reply_attempted=lambda request: False, permissions=None):
        self.workspace = workspace
        self.events = []
        self.journal = []
        self.prepared = set()
        self.owned = True
        self.auto_action = 0
        self.driver = CodexDriver(
            workspace=str(workspace), binary=str(binary), home=str(workspace / "custom-home"),
            connection_id="connected", owner_epoch=7, record=self.record, emit=self.emit,
            owner_guard=self.guard, prepare_prompt=self.prepare, prepare_callback_error=self.prepare_error,
            reply_attempted=reply_attempted, permissions=permissions,
        )
        self.startup = CodexBinding("task", "operation-1", "local-turn-1")

    def record(self, evidence):
        self.journal.append(evidence)
        return {"seq": len(self.journal)}

    def emit(self, event):
        self.events.append(event)

    @contextmanager
    def guard(self, _binding):
        if not self.owned:
            raise CodexError("binding_mismatch", "Fixture task owner changed")
        yield

    def prepare(self, binding, thread, client):
        assert self.by_kind("thread_bound")[-1]["thread_id"] == thread
        assert not any(row["method"] == "turn/start" and row["action_id"] == binding.action_id for row in self.journal)
        assert binding.operation_id not in self.prepared
        self.prepared.add(binding.operation_id)

    def prepare_error(self, event):
        self.auto_action += 1
        return CodexBinding(event["task_id"], event["operation_id"], event["turn_id"], f"auto-{self.auto_action}", 1)

    def by_kind(self, kind):
        return [event for event in self.events if event["kind"] == kind]

    def frames(self):
        return [json.loads(line) for line in (self.workspace / "wire.jsonl").read_text().splitlines()]

    def await_kind(self, kind, count=1):
        deadline = monotonic() + 30
        while len(self.by_kind(kind)) < count and monotonic() < deadline:
            self.driver.poll(0.05)
        found = self.by_kind(kind)
        assert len(found) >= count, self.events
        return found


def action(turn=1, name="prompt"):
    return CodexBinding("task", f"operation-{turn}", f"local-turn-{turn}", f"{name}-{turn}", 1)


@pytest.fixture
def codex_binary(tmp_path):
    binary = tmp_path / "fake-app-server"
    binary.write_text(f"#!{sys.executable} -S\n" + PEER, encoding="utf-8")
    binary.chmod(0o700)
    return binary


@pytest.fixture
def app_server(tmp_path, monkeypatch, codex_binary):
    sessions = []

    def create(mode, **kwargs):
        monkeypatch.setenv("CHANCERY_CODEX_TEST_MODE", mode)
        with_path = tmp_path / str(len(sessions))
        with_path.mkdir()
        session = Session(with_path, codex_binary, **kwargs)
        sessions.append(session)
        return session

    yield create
    for session in sessions:
        assert session.driver.shutdown()["resources_released"]


def test_new_and_followup_preserve_config_and_answer(app_server):
    session = app_server("normal")
    driver = session.driver
    opened = driver.open(session.startup)
    assert opened["version"] == "8.4.2-test"
    assert opened["config"]["approvalsReviewer"] == "user"
    assert opened["config"]["sandbox"] == {"type": "readOnly"}
    assert session.by_kind("thread_started")[0]["thread_id"] == "native-thread"
    assert driver.start_turn(action(), "client-1", "run") == "turn-1"
    assert session.await_kind("terminal")[0]["stop_reason"] == "completed"
    assert session.await_kind("answer")[0]["text"] == "正文 turn-1"
    assert session.by_kind("native_start")[0]["native_turn_id"] == "turn-1"
    assert driver.start_turn(action(2), "client-2", "run again", context="previous work",
                             model="explicit", reasoning_effort="low") == "turn-2"
    assert session.await_kind("terminal", 2)[1]["turn_id"] == "local-turn-2"
    assert session.await_kind("answer", 2)[1]["text"] == "正文 turn-2"
    assert session.by_kind("configuration")[0]["config"] == opened["config"] | {
        "model": "explicit", "reasoningEffort": "low",
    }
    frames = session.frames()
    assert frames[0]["params"]["capabilities"] == {
        "experimentalApi": True, "optOutNotificationMethods": ["account/rateLimits/updated"],
    }
    assert session.by_kind("initialized")[0]["requested_notification_opt_out"] == ["account/rateLimits/updated"]
    assert frames[1] == {"method": "initialized"}
    assert frames[2]["params"] == {"cwd": str(session.workspace), "historyMode": "paginated"}
    first, second = [frame["params"] for frame in frames if frame.get("method") == "turn/start"]
    assert set(first) == {"threadId", "clientUserMessageId", "input"}
    assert (second["threadId"], second["model"], second["effort"]) == ("native-thread", "explicit", "low")
    assert second["input"][0]["text"].endswith("previous work")
    assert [(e["operation_id"], e["write_status"]) for e in session.by_kind("write_receipt")] == [
        ("operation-1", "written"), ("operation-2", "written"),
    ]
    assert len([frame for frame in frames if frame.get("method") == "thread/items/list"]) == 4


def test_plan_and_diff_progress_are_bound_and_omit_native_bodies(app_server):
    session = app_server("progress-updates")
    driver = session.driver
    driver.open(session.startup)
    assert driver.start_turn(action(), "client-1", "run") == "turn-1"
    assert session.await_kind("answer")[0]["text"] == "正文 turn-1"

    methods = {"turn/plan/updated", "turn/diff/updated"}
    events = [event for event in session.by_kind("progress") if event["method"] in methods]
    assert {(event["turn_id"], event["native_turn_id"]) for event in events} == {("local-turn-1", "turn-1")}
    assert [event["progress"] for event in events] == [
        {"plan": [{"step": "Set up test", "status": "completed"}, {"step": "Verify changes", "status": "inProgress"}]},
        {"changed_file_count": 2},
        {"changed_file_count": 0},
    ]
    wire = json.dumps(session.journal)
    for excluded in ("wrong-thread plan", "token=private", "private explanation", "old-private-file", "private contents",
                     "unsupported diff", "private stdout", "item/commandExecution/outputDelta"):
        assert excluded not in wire


@pytest.mark.parametrize("resume", [False, True])
def test_workspace_network_permissions_use_native_fields_and_readback(app_server, resume):
    permissions = {"sandbox": "workspace-write+network", "approval_policy": "never"}
    session = app_server("network-ok", permissions=permissions)
    thread_id = "native-thread" if resume else None
    opened = session.driver.open(session.startup, thread_id=thread_id, resume=resume)
    assert opened["permissions"] == {"effective": permissions, "requested": permissions}
    session.driver.start_turn(action(), "client-1", "run")
    assert session.await_kind("answer")[0]["text"].startswith("正文 turn-")
    requests = {frame["method"]: frame["params"] for frame in session.frames() if "params" in frame}
    thread_request = requests["thread/resume" if resume else "thread/start"]
    assert thread_request["sandbox"] == "workspace-write"
    assert thread_request["approvalPolicy"] == "never"
    assert thread_request["config"] == {"sandbox_workspace_write": {"network_access": True}}
    assert requests["turn/start"]["sandboxPolicy"] == {"type": "workspaceWrite", "networkAccess": True}
    assert requests["turn/start"]["approvalPolicy"] == "never"


@pytest.mark.parametrize("mode", ["network-denied", "network-missing"])
def test_workspace_network_permissions_require_boolean_readback_before_writing(app_server, mode):
    session = app_server(mode, permissions={"sandbox": "workspace-write+network", "approval_policy": "never"})
    with pytest.raises(CodexError, match="did not confirm") as failure:
        session.driver.open(session.startup, thread_id="native-thread", resume=True)
    assert failure.value.code == "permission_not_applied"
    assert not any(frame.get("method") == "turn/start" for frame in session.frames())


def test_codex_does_not_write_prompt_after_partial_native_settings_readback(app_server):
    session = app_server("partial-settings")
    session.driver.open(session.startup)
    effects = []
    record_effect = lambda changes, states, source: effects.append((changes, states, source))
    expected = {"model": "new-model", "reasoning_effort": "low"}
    with pytest.raises(CodexError) as failure:
        session.driver.verify_settings(action(), expected, record_effect)
    assert failure.value.code == "native_settings_mismatch"
    assert [row[1] for row in effects] == [
        {"model": "attempting", "reasoning_effort": "attempting"},
        {"model": "applied", "reasoning_effort": "not_applied"},
    ]
    assert effects[1][2]["seq"] > 0
    with pytest.raises(CodexError, match="did not confirm"):
        session.driver.start_turn(action(), "client-1", "must remain local")
    assert not any(frame.get("method") == "turn/start" for frame in session.frames())
    # The next operation inherits a confirmed baseline, correcting the drift
    # without taking the unsuccessful operation's model as the default.
    inherited = {"model": "native-default", "reasoning_effort": "high"}
    assert session.driver.verify_settings(action(2), inherited, record_effect) == inherited
    assert effects[-1][1] == {"model": "applied"}


@pytest.mark.parametrize(("mode", "bound"), [("lost-ack", True), ("missing", False), ("ambiguous", False)])
def test_recovery_only_uses_paginated_history(app_server, short_codex_start_receipt, mode, bound):
    session = app_server(mode)
    driver = session.driver
    driver.open(session.startup)
    short_codex_start_receipt(driver)
    turn = driver.start_turn(action(), "client-1", "run")
    assert (turn == "turn-1") is bound
    if bound:
        assert session.by_kind("turn_bound")[0]["method"] == "thread/items/list"
        assert session.await_kind("terminal")[0]["prompt_terminal"] is True
        assert session.await_kind("answer")[0]["final"] is True
    else:
        assert session.by_kind("turn_bound") == []
        assert session.by_kind("terminal") == []
        diagnostic = session.by_kind("diagnostic")[-1]
        assert diagnostic["acceptance"] == "native_prompt_send_unknown"
        assert diagnostic["write_status"] == "written"
    with pytest.raises(CodexError, match="already entered"):
        driver.start_turn(action(), "client-1", "run")
    sent = session.frames()
    assert sum(f.get("method") == "turn/start" for f in sent) == 1
    assert {f.get("params", {}).get("cursor") for f in sent} >= {"turn-page", "item-page"}
    if bound:
        assert sum(f.get("method") == "thread/items/list" for f in sent) == 2


def test_recovery_reads_answer_again_if_turn_finishes_during_history_scan(app_server, short_codex_start_receipt):
    session = app_server("lost-ack-finishes-during-history")
    driver = session.driver
    driver.open(session.startup)
    short_codex_start_receipt(driver)

    assert driver.start_turn(action(), "client-1", "run") == "turn-1"
    answers = session.await_kind("answer")
    assert len(answers) == 1 and answers[0]["final"] and answers[0]["text"] == "正文 turn-1"
    assert session.by_kind("terminal")[0]["prompt_terminal"]
    frames = session.frames()
    assert sum(f.get("method") == "turn/start" for f in frames) == 1
    assert [f["params"].get("cursor") for f in frames if f.get("method") == "thread/items/list"] == [
        None, "item-page", None, "item-page",
    ]


@pytest.mark.parametrize("stage", ["record", "emit"])
def test_written_receipt_is_retained_when_persistence_fails(app_server, monkeypatch, stage):
    session = app_server("normal")
    driver = session.driver
    driver.open(session.startup)
    sink_name = f"_{stage}"
    sink = getattr(driver, sink_name)
    failures = 0

    def fail_first_receipt(evidence):
        nonlocal failures
        receipt = evidence.get("direction") == "local" or evidence.get("kind") == "write_receipt"
        if receipt and failures == 0:
            failures += 1
            raise OSError("test receipt storage unavailable")
        return sink(evidence)

    monkeypatch.setattr(driver, sink_name, fail_first_receipt)

    with pytest.raises(CodexError) as caught:
        driver.start_turn(action(), "client-1", "run")
    assert caught.value.code == "native_receipt_unavailable"
    assert caught.value.write_status == "written"
    provisional_record = session.journal[caught.value.native_record_ref["seq"] - 1]
    assert provisional_record["direction"] == ("out" if stage == "record" else "local")
    assert provisional_record["action_id"] == "prompt-1"
    assert session.by_kind("write_receipt") == []

    driver.poll()
    receipt, = session.by_kind("write_receipt")
    assert receipt["write_status"] == "written" and receipt["action_id"] == "prompt-1"
    assert len([row for row in session.journal if row["direction"] == "local" and row["method"] == "turn/start"]) == 1
    assert driver.recover_turn(action(), "client-1") == "turn-1"
    assert session.await_kind("terminal")[0]["prompt_terminal"]
    assert session.await_kind("answer")[0]["final"]
    assert sum(f.get("method") == "turn/start" for f in session.frames()) == 1


def test_unmatched_history_preserves_complete_write_with_receipt_storage_unavailable(app_server, monkeypatch):
    session = app_server("missing")
    driver = session.driver
    driver.open(session.startup)

    def fail_receipt(evidence):
        if evidence["direction"] == "local" and evidence["method"] == "turn/start":
            raise OSError("test receipt storage unavailable")
        return session.record(evidence)

    monkeypatch.setattr(driver, "_record", fail_receipt)
    with pytest.raises(CodexError) as caught:
        driver.start_turn(action(), "client-1", "run")
    assert caught.value.write_status == "written"
    assert driver.recover_turn(action(), "client-1") is None
    diagnostic = session.by_kind("diagnostic")[-1]
    assert diagnostic["acceptance"] == "native_prompt_send_unknown"
    assert diagnostic["write_status"] == "written"
    assert sum(f.get("method") == "turn/start" for f in session.frames()) == 1


def test_conflicting_writer_is_read_only_and_bare_interruption_is_not_terminal(app_server):
    session = app_server("conflict")
    driver = session.driver
    with pytest.raises(CodexError) as caught:
        driver.open(session.startup, thread_id="native-thread", resume=True)
    assert caught.value.code == "native_owner_conflict"
    assert driver.recover_turn(session.startup, "client-recovered") == "recovered"
    assert session.by_kind("native_start")[0]["method"] == "thread/turns/list"
    assert not session.by_kind("terminal")
    with pytest.raises(CodexError) as caught:
        driver.interrupt(action(name="cancel"), "recovered")
    assert caught.value.code == "native_owner_conflict"
    with pytest.raises(CodexError):
        driver.start_turn(action(2), "client-2", "new")
    assert not any(f.get("method") in ("turn/start", "turn/interrupt") for f in session.frames())


def test_cancel_uses_original_turn_terminal_and_prevents_append(app_server):
    session = app_server("normal")
    driver = session.driver
    driver.open(session.startup)
    assert driver.start_turn(action(), "client-1", "waiting") == "turn-1"
    with pytest.raises(CodexError) as blocked:
        driver.start_turn(action(2), "client-2", "do not append")
    assert blocked.value.code == "native_turn_unsettled"
    assert driver.interrupt(action(name="cancel"), "turn-1") == {}
    assert not session.by_kind("terminal")
    terminal = session.await_kind("terminal")[0]
    assert terminal["stop_reason"] == "interrupted" and terminal["state"] == "cancelled"
    assert terminal["prompt_terminal"] and not terminal["final"]
    assert [f["params"]["turnId"] for f in session.frames() if f.get("method") == "turn/interrupt"] == ["turn-1"]


def test_callback_scopes_typed_ids_unsupported_and_secret_evidence(app_server):
    session = app_server("unbound")
    driver = session.driver
    driver.open(session.startup)
    driver.start_turn(action(), "client-1", "callbacks")
    callbacks = {event["request"]["rpc_id"]: event for event in session.await_kind("callback", 6)}
    assert list(callbacks) == [0, "0", 5, 6, 7, 8]
    assert callbacks[8]["blocking"] is False
    assert [option["decision"] for option in callbacks[0]["options"]][0::2] == ["accept", "cancel"]
    assert not any(option["decision"] == "decline" for option in callbacks[0]["options"])
    assert callbacks[5]["file_changes"][0]["path"] == "probe.txt"

    def answer(ident, **kwargs):
        entry = callbacks[ident]
        return driver.respond(action(name=f"answer-{ident}-{type(ident).__name__}"), entry["request"],
                              scope_sha256=entry["scope_sha256"], **kwargs)

    with pytest.raises(CodexError, match="not offered"):
        answer(0, option_id="decline")
    with pytest.raises(CodexError, match="exceeds"):
        answer(6, content={"permissions": {"fileSystem": {"write": ["other.txt"]}}})
    with pytest.raises(CodexError, match="original Codex form"):
        answer(7, content={"pick": "other"})
    answer(0, option_id="accept")
    answer("0", option_id="cancel")
    answer(5, action="decline")
    answer(6, content={"permissions": {"fileSystem": {"write": ["probe.txt"]}}})
    answer(7, content={"pick": "a"})
    answer(8, content={"answers": {"secret": {"answers": ["secret-test-marker"]}}})
    assert len(session.await_kind("callback_resolved", 6)) == 6
    with pytest.raises(CodexError) as closed:
        answer("0", option_id="accept")
    assert closed.value.code == "binding_mismatch"

    def peer_resolutions():
        driver.poll(0.05)
        return [row["frame"]["params"]["requestId"] for row in session.journal
                if row["direction"] == "in" and row["method"] == "serverRequest/resolved"]

    # The valid callbacks can resolve while error replies are still unread.
    eventually(peer_resolutions, lambda resolved: 12 in resolved)
    replies = [f for f in session.frames() if "method" not in f]
    assert [(f["id"], f["error"]["code"]) for f in replies if "error" in f] == [(9, -32601), (10, -32601), (12, -32602)]
    results = {f["id"]: f["result"] for f in replies if "result" in f}
    assert results[0] == {"decision": "accept"} and results["0"] == {"decision": "cancel"}
    assert results[6] == {"permissions": {"fileSystem": {"write": ["probe.txt"]}}, "scope": "turn"}
    assert results[8]["answers"]["secret"]["answers"] == ["secret-test-marker"]
    evidence = json.dumps(session.journal)
    assert all(value not in evidence for value in ("secret-test-marker", "private-url", "private-token"))


def test_read_only_observer_reports_callback_without_writing_an_error(app_server):
    session = app_server("read-only")
    session.driver.open(session.startup, thread_id="native-thread")
    assert session.await_kind("diagnostic")[0]["code"] == "unsupported_native_callback"
    assert all("method" in f for f in session.frames())


def test_replayed_previous_reply_and_old_connection_never_write(app_server):
    session = app_server("reattach", reply_attempted=lambda request: request["rpc_id"] == 0)
    driver = session.driver
    driver.open(session.startup, thread_id="native-thread", resume=True)
    assert driver.recover_turn(session.startup, "client-recovered", "recovered") == "recovered"
    request = session.await_kind("callback")[0]
    assert request["respondable"] is False
    for identity in (request["request"], {**request["request"], "connection_id": "older"}):
        with pytest.raises(CodexError) as caught:
            driver.respond(action(name="reply"), identity, option_id="accept", scope_sha256=request["scope_sha256"])
        assert caught.value.code == "binding_mismatch"
    assert all("method" in f for f in session.frames())


def test_live_history_conflict_keeps_terminal_and_withholds_final(app_server):
    session = app_server("body-conflict")
    session.driver.open(session.startup)
    session.driver.start_turn(action(), "client-1", "run")
    assert session.await_kind("terminal")[0]["prompt_terminal"]
    answer = session.await_kind("answer")[0]
    assert not answer["final"] and answer["reason"] == "native_answer_source_conflict" and "text" not in answer


def test_paginated_final_is_deliverable_without_live_progress_in_history(app_server):
    session = app_server("history-only-final")
    session.driver.open(session.startup)
    session.driver.start_turn(action(), "client-1", "run")

    terminal, = session.await_kind("terminal")
    answer, = session.await_kind("answer")
    assert terminal["prompt_terminal"] and not terminal["final"]
    assert answer["final"] and answer["text"] == "正文 turn-1"
    assert [row["frame"]["params"]["item"]["phase"] for row in session.journal
            if row["method"] == "item/completed"] == ["commentary", "partial_answer", "final_answer"]


def test_protocol_rejection(app_server):
    session = app_server("incompatible")
    with pytest.raises(CodexError) as caught:
        session.driver.open(session.startup)
    assert caught.value.code == "native_protocol_unsupported"
    assert [f["method"] for f in session.frames()] == ["initialize"]


def test_offline_binary_version(codex_binary):
    status = provider_status(str(codex_binary), timeout=30)
    assert status["version"] == "codex-cli 8.4.2-test" and status["version_probe_ok"] is True


def test_offline_binary_version_timeout(codex_binary, monkeypatch):
    monkeypatch.setenv("CHANCERY_CODEX_TEST_MODE", "version-timeout")
    run = subprocess.run
    timeouts = []

    def track_timeout(argv, **kwargs):
        try:
            return run(argv, **kwargs)
        except subprocess.TimeoutExpired as error:
            timeouts.append((error.cmd, error.timeout))
            raise

    monkeypatch.setattr(subprocess, "run", track_timeout)
    status = provider_status(str(codex_binary))
    assert timeouts == [([str(codex_binary), "--version"], 2.0)]
    assert status["version"] is None and status["version_probe_ok"] is False
    assert status["installed"] is True and status["binary_available"] is True
    assert status["availability"] == "not_live_verified"
