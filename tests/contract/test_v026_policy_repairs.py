"""Check write, capacity and resource invariants through MCP and offline peers."""

from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from chancery.common import dumps, utc_now
from chancery.hosts import CODEX_CEILING_BYTES
from chancery.policy.store import publish_policy, read_file
from chancery.state import State
from chancery.state.policy_file import INITIAL_POLICY, write_policy
from chancery.state.v026 import AdmissionKey, AdmissionRecord, OperationRef
from chancery.state.v026_store import admissions, observations
from chancery.tasks.records import new_id, new_operation, prompt_action, task_row, update_task_head
from tests.contract.mcp_cases import (
    accepted, db_read, details, eventually, native_recv, native_result, native_session, pages, plan_acp_resume,
    prompt, refused, retired, settled,
)
from tests.contract.test_v024_migration import USAGE_PROMPT, publish_native_usage
from tests.contract.test_v025_admission import WORKSPACE, WORKSPACE_NATIVE, permission_opening, permission_turn
from tests.contract.test_v025_steer import INSTRUCTION
from tests.contract.test_v026_agy_respond import _start as agy_start
from tests.contract.test_v026_native_watch import _watch_argv, _watch_env
from tests.contract.v024_cases import connect, plan_acp
from tests.contract.v024_codex_cases import active_turn, begin_codex, final_turn, opening
from tests.peers.codex_frames import history_steps, steer_steps, turn_steps
from tests.peers.control import startup_steps
from tests.unit.codex_service_cases import child_probe


def _drift_steps(lab, provider, session, *, previous_rpc=0, resume=False, other_session=False, late=False,
                 attached=False):
    if provider == "agy":
        steps = agy_start(lab, session)
        change = {"sessionUpdate": "current_mode_update", "currentModeId": "accept-edits"}
    else:
        steps = startup_steps(provider, lab.workspace, session_id=session, resume=resume, negotiate=False)
        options = deepcopy(steps[-1]["send"]["result"]["configOptions"])
        if attached:
            steps = []
        settings = [("model", options[0]["currentValue"]), ("reasoning_effort", "high")] if provider == "dsh" else [
            ("mode", "yolo"),
        ]
        for index, (config_id, value) in enumerate(settings):
            label = f"settings-{index}"
            next(option for option in options if option["id"] == config_id)["currentValue"] = value
            steps.extend([
                {"recv": {"method": "session/set_config_option", "params": {
                    "configId": config_id, "value": value, "sessionId": session,
                }}, "capture_id": label},
                {"send": {"result": {"configOptions": deepcopy(options)}}, "reply_to": label},
            ])
        if provider == "dsh":
            next(option for option in options if option["id"] == "reasoning_effort")["currentValue"] = "off"
            change = {"sessionUpdate": "config_option_update", "configOptions": options}
        else:
            change = {"sessionUpdate": "current_mode_update", "currentModeId": "default"}

    request_count = sum("recv" in step for step in steps)
    update = {"jsonrpc": "2.0", "method": "session/update",
              "params": {"sessionId": "other-session" if other_session else session, "update": change}}
    if late:
        return [*steps, {"gate": "before-setting-update"}, {"send": update}]
    confirmation = {"jsonrpc": "2.0", "id": previous_rpc + request_count, **steps.pop()["send"]}
    # The final confirmation and the newer observation arrive in one pipe write.
    steps.append({"raw": dumps(confirmation) + "\n" + dumps(update) + "\n"})
    return steps


@pytest.mark.parametrize(("provider", "cold"), [("dsh", False), ("dsh", True), ("kimi", False), ("agy", False)])
def test_acp_uses_latest_bound_settings_before_prompt(lab, enable_agy, provider, cold):
    mcp = connect(lab)
    session = native_session(provider, "drift-check")
    connection, previous_rpc = 1, 0
    if cold:
        plan_acp(lab, provider, "establish baseline", session=session)
        original = accepted(mcp.dispatch(provider, instruction="establish baseline"), provider)
        task = original["task_id"]
        settled(mcp, task)
        retired(lab, mcp, task)
        previous_rpc = max(frame["id"] for frame in lab.peers.received(provider) if "id" in frame)
        with closing(State(lab.root)) as state, state.read() as db:
            baseline = observations.confirmed_settings(db, OperationRef(provider, task, original["operation_id"]))
        assert baseline["reasoning_effort"]["value"] == "high"
        connection = 2
    lab.peers.plan(provider, _drift_steps(lab, provider, session, previous_rpc=previous_rpc, resume=cold),
                   connection=connection)
    if cold:
        args = {"task_id": task, "request_key": "drift", "instruction": "second prompt"}
        tool = "followup"
    else:
        args = {"provider": provider, "workspace": str(lab.workspace), "request_key": "drift",
                "instruction": "first prompt"}
        if provider == "dsh":
            args["reasoning_effort"] = "high"
        if provider == "agy":
            args["model"] = "gemini-4-neon"
        tool = "dispatch"
    receipt = accepted(mcp.call(tool, **args), provider)
    task, operation = receipt["task_id"], receipt["operation_id"]
    view = eventually(lambda: mcp.call("status", task_id=task),
                      lambda body: body["operation_id"] == operation and body["write_status"] in {"written", "not_written"})
    assert view["write_status"] == "not_written", (view["write_status"], view["acceptance"])
    assert view["acceptance"] == "prompt_not_sent"
    assert view["diagnostic"]["origin"] == "local_configuration_drift"
    assert not lab.peers.received(provider, connection=connection, method="session/prompt")
    assert db_read(lab, "SELECT state,release_basis FROM v026_capacity WHERE operation_id=?", (operation,)) == [
        ("released", "not_sent"),
    ]
    [(effects_json,)] = db_read(lab, "SELECT side_effects_json FROM v026_operation WHERE operation_id=?", (operation,))
    effects = json.loads(effects_json)
    attempts = {effect["action_id"] for effect in effects if effect["state"] == "attempting"}
    assert attempts and attempts == {effect["action_id"] for effect in effects if effect["state"] == "applied"}
    same = mcp.call(tool, **args)
    assert same["replayed"] and same["operation_id"] == operation
    with closing(State(lab.root)) as state, state.read() as db:
        saved = observations.confirmed_settings(db, OperationRef(provider, task, operation))
    assert saved == (baseline if cold else None)


def test_acp_setting_notification_from_another_session_keeps_bound_prompt(lab):
    session = native_session("dsh", "original-session")
    lab.peers.plan("dsh", [
        *_drift_steps(lab, "dsh", session, other_session=True),
        prompt(session, "original"), native_result("original", stopReason="end_turn"),
    ])
    mcp = connect(lab)
    receipt = accepted(mcp.dispatch("dsh", reasoning_effort="high"), "dsh")
    head = settled(mcp, receipt["task_id"])
    assert head["operation_id"] == receipt["operation_id"]
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1


def test_dsh_hot_followup_stops_on_a_newer_setting_notice(lab):
    env = child_probe(lab, """
        from chancery.tasks.controller import Controller

        Controller._ready_to_retire = lambda self: False
    """)
    session = native_session("dsh", "still-attached")
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session),
        prompt(session, "original"), native_result("original", stopReason="end_turn"),
        *_drift_steps(lab, "dsh", session, previous_rpc=5, attached=True),
    ])
    mcp = connect(lab, env=env)
    original = accepted(mcp.dispatch("dsh"), "dsh")
    task = original["task_id"]
    assert settled(mcp, task)["attached"]
    next_turn = accepted(mcp.call("followup", task_id=task, request_key="hot", instruction="stay attached"), "dsh")
    view = eventually(lambda: mcp.call("status", task_id=task),
                      lambda body: body["operation_id"] == next_turn["operation_id"]
                      and body["write_status"] in {"written", "not_written"})
    assert view["write_status"] == "not_written", view["acceptance"]
    assert view["diagnostic"]["origin"] == "local_configuration_drift"
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1
    assert not lab.peers.events("dsh", connection=2)


def test_acp_rechecks_update_received_after_prompt_intent(lab):
    entered = lab.directory / "prompt-at-transport"
    env = child_probe(lab, f"""
        import json
        from pathlib import Path
        from threading import Event
        from chancery.native.transport import Transport
        from chancery.tasks.controller import Controller

        update_received = Event()
        receive, send = Controller._receive, Transport.send

        def observe(self, connection, raw, message, **kwargs):
            receive(self, connection, raw, message, **kwargs)
            if message and message.get("method") == "session/update":
                update_received.set()

        def pause(self, raw, **kwargs):
            if json.loads(raw).get("method") == "session/prompt":
                Path({str(entered)!r}).touch()
                assert update_received.wait(10)
            return send(self, raw, **kwargs)

        Controller._receive, Transport.send = observe, pause
    """)
    session = native_session("dsh", "write-boundary")
    lab.peers.plan("dsh", _drift_steps(lab, "dsh", session, late=True))
    mcp = connect(lab, env=env)
    task = accepted(mcp.dispatch("dsh", reasoning_effort="high"), "dsh")["task_id"]
    eventually(entered.exists, bool)
    lab.peers.release("dsh", "before-setting-update")
    view = eventually(lambda: mcp.call("status", task_id=task),
                      lambda body: body["write_status"] in {"written", "not_written"})
    assert view["write_status"] == "not_written", view["acceptance"]
    assert view["diagnostic"]["raw_error"]["origin"] == "local_configuration_drift"
    assert not lab.peers.received("dsh", method="session/prompt")


STEER_POLICY = b"""schema=1
[permissions.codex]
allowed=["native/native","workspace-write/never"]
default="workspace-write/never"

[routes.saved.permissions.codex]
allowed=["native/native","workspace-write/never"]
default="native/native"
"""


def _tighten_steer_policy(lab):
    with closing(State(lab.root)) as state:
        narrowed = STEER_POLICY.replace(
            b'allowed=["native/native","workspace-write/never"]\ndefault="workspace-write/never"',
            b'allowed=["native/native"]\ndefault="native/native"',
        )
        publish_policy(state, narrowed, expected_revision=read_file(state.root).revision, source="policy_edit")


@pytest.mark.parametrize("keep_flag", [False, True], ids=["imported-route", "retained-legacy-flag"])
def test_codex_steer_checks_current_policy_and_replays_original(lab, keep_flag):
    with closing(State(lab.root)):
        write_policy(lab.root, STEER_POLICY)
    flags = ("--codex-allow-permission", "workspace-write/never") if keep_flag else ()
    mcp = connect(lab, "--route-id", "saved", *flags, codex=True)
    lab.peers.plan("codex", [
        *permission_opening(lab, WORKSPACE, WORKSPACE_NATIVE), *history_steps(lab.workspace),
        *permission_turn(WORKSPACE, WORKSPACE_NATIVE), *steer_steps(INSTRUCTION),
        {"respond_to": {"recv": {"method": "turn/steer"}, "send": {"result": {}}}},
        {"gate": "after-steer"}, *final_turn(lab),
    ])
    receipt = accepted(mcp.dispatch("codex"), "codex")
    turn = active_turn(mcp, receipt)
    args = {"task_id": receipt["task_id"], "instruction": INSTRUCTION, "request_key": "first-correction"}
    sent = mcp.call("steer", **args)
    assert sent.get("state") == "accepted", sent
    assert (sent["task_id"], sent["turn_id"]) == (receipt["task_id"], turn["turn_id"])
    lab.peers.wait_gate("codex", "after-steer")
    _tighten_steer_policy(lab)
    replay = mcp.call("steer", **args)
    assert replay["replayed"] and replay["steer_id"] == sent["steer_id"]
    rejected = mcp.call("steer", **(args | {"request_key": "second-correction"}))
    refused(rejected, "permission_not_allowed")
    assert rejected["allowed_permissions"] == ["native/native"]
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    assert db_read(lab, "SELECT count(*) FROM v025_steer") == [(1,)]
    lab.peers.release("codex", "after-steer")
    eventually(lambda: mcp.call("status", task_id=args["task_id"]), lambda item: item["prompt_terminal"])


def test_codex_steer_rechecks_policy_at_first_byte(lab):
    entered, release = lab.directory / "steer-admitted", lab.directory / "try-steer"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.codex import CodexDriver

        steer = CodexDriver.steer
        entered, release = Path({str(entered)!r}), Path({str(release)!r})

        def paused_steer(self, *args):
            entered.touch()
            deadline = monotonic() + 10
            while not release.exists() and monotonic() < deadline:
                sleep(0.01)
            assert release.exists()
            return steer(self, *args)

        CodexDriver.steer = paused_steer
    """)
    with closing(State(lab.root)):
        write_policy(lab.root, STEER_POLICY)
    mcp = connect(lab, "--route-id", "saved", "--codex-allow-permission", "workspace-write/never",
                  codex=True, env=env)
    fallback = steer_steps(INSTRUCTION)[0]
    lab.peers.plan("codex", [
        *permission_opening(lab, WORKSPACE, WORKSPACE_NATIVE), *history_steps(lab.workspace),
        *permission_turn(WORKSPACE, WORKSPACE_NATIVE),
        {"respond_to": {"recv": fallback["recv"], "send": {"result": {}}}}, {"gate": "turn-open"},
    ])
    receipt = accepted(mcp.dispatch("codex"), "codex")
    active_turn(mcp, receipt)
    lab.peers.wait_gate("codex", "turn-open")
    args = {"task_id": receipt["task_id"], "instruction": INSTRUCTION, "request_key": "gate-correction"}
    rpc = mcp.begin_call("steer", **args)
    try:
        eventually(entered.exists, bool)
        _tighten_steer_policy(lab)
    finally:
        release.touch()
    result = mcp.receive_call(rpc)
    assert result.get("state") == "not_written", result
    assert not lab.peers.received("codex", method="turn/steer")
    replay = mcp.call("steer", **args)
    assert replay["replayed"] and replay["steer_id"] == result["steer_id"]
    lab.peers.release("codex", "turn-open")


def _fill_capacity(lab, count):
    with closing(State(lab.root)) as state:
        revision = write_policy(lab.root, INITIAL_POLICY + f"\n[delegation]\nmax_active={count}\n".encode())
        audit = Mock(invocation_id="capacity-fixture")
        with state.write() as db:
            for index in range(count):
                task = new_id()
                db.execute("""
                    INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,head_json)
                    VALUES (?,'kimi',?,?,'{}',?,'{}')
                """, (task, str(lab.workspace), str(lab.workspace), utc_now()))
                key = AdmissionKey("kimi", "dispatch", f"held-{index}", f"fingerprint-{index}", 2)
                operation = new_operation(db, task_row(db, task), (key.provider, key.kind, key.request_key, key.fingerprint),
                                          "synthetic occupied slot", audit)
                op = OperationRef("kimi", task, operation["operation_id"])
                label = ("sample", "<&`\n界" * 8, "API_KEY=synthetic-label")[index % 3]
                admissions.reserve(db, key, AdmissionRecord(
                    op, prompt_action(db, op.operation_id)["action_id"], revision, "default", "codex",
                    operation["accepted_at"], label, {},
                ), limit=None)
                if index == 1:
                    observations.mark_send_unknown(db, op)


def test_capacity_budget_counts_the_final_mcp_frame(lab):
    mcp = connect(lab, family="codex")
    plan_acp(lab, "dsh", "offline prompt")
    original = accepted(mcp.dispatch("dsh"), "dsh")
    settled(mcp, original["task_id"])
    retired(lab, mcp, original["task_id"])
    _fill_capacity(lab, 200)
    follow = {"task_id": original["task_id"], "request_key": "full-followup", "instruction": "do not start"}
    dispatch = {"provider": "dsh", "request_key": "full-dispatch", "instruction": "do not start",
                "workspace": str(lab.workspace)}
    sizes = []
    for rpc_id, (tool, args) in zip(("capacity-dispatch", "字\\\"" * 100), (("dispatch", dispatch), ("followup", follow))):
        receipt = mcp.call(tool, rpc_id=rpc_id, **args)
        refused(receipt, "capacity_reached")
        assert receipt["accepted"] is False and receipt["prompt_write"] == "not_started"
        assert receipt["readback"] == {"tool": "info", "section": "calls"}
        assert receipt["stage"] == "admission" and receipt["invocation_id"]
        assert (receipt["limit"], receipt["active"], receipt["uncertain"], receipt["available"]) == (200, 200, 1, 0)
        assert receipt["occupants_truncated"] is True
        assert receipt["read"]["tool"] == "wait"
        refs = receipt["read"]["arguments"]["tasks"]
        assert refs and all(ref["task_id"] == owner["task_id"]
                            for ref, owner in zip(refs, receipt["occupants"], strict=True))
        assert receipt["occupants"][1]["label"].startswith('"\\u003c\\u0026\\u0060')
        assert receipt["occupants"][2]["label"] == '"[redacted]"'
        selected = mcp.call("wait", tasks=refs[:1], seconds=0)
        assert refs[0]["operation_id"] in json.dumps(selected)
        sizes.append(mcp.wire_size(rpc_id))
    assert max(sizes) <= CODEX_CEILING_BYTES, sizes
    assert db_read(lab, "SELECT count(*) FROM v026_operation") == [(201,)]
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1


def _retirement_gate(lab, provider, result):
    entered, release = lab.directory / "retiring", lab.directory / "finish-retirement"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.native.transport import Transport
        from chancery.native.codex.resources import CodexProcessTree

        shutdown = Transport.shutdown
        entered, release = Path({str(entered)!r}), Path({str(release)!r})

        def paused_shutdown(self, *args, **kwargs):
            entered.touch()
            deadline = monotonic() + 10
            while not release.exists() and monotonic() < deadline:
                sleep(0.01)
            assert release.exists()
            facts = shutdown(self, *args, **kwargs)
            if {provider == "dsh" and result == "retryable"!r}:
                facts.update(process_exited=False, resources_released=False)
            return facts

        Transport.shutdown = paused_shutdown
        if {provider == "codex" and result != "closed"!r}:
            wait = CodexProcessTree.wait_for_exit

            def process_tree(self, *args, **kwargs):
                return wait(self, *args, **kwargs) | {{
                    "process_tree_exit": {"alive" if result == "retryable" else "unknown"!r},
                    "resources_released": False,
                }}

            CodexProcessTree.wait_for_exit = process_tree
    """)
    return env, entered, release


@pytest.mark.parametrize(("provider", "result"), [
    ("dsh", "closed"), ("dsh", "retryable"), ("codex", "closed"), ("codex", "retryable"), ("codex", "unconfirmed"),
])
def test_retirement_receipt_is_shared_and_lock_release_has_its_own_evidence(lab, provider, result):
    env, entered, release = _retirement_gate(lab, provider, result)
    owner = connect(lab, env=env, codex=provider == "codex")
    contender = connect(lab, codex=provider == "codex")
    if provider == "codex":
        lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab)])
    else:
        plan_acp(lab, provider, "offline prompt")
    receipt = accepted(owner.dispatch(provider), provider)
    task = receipt["task_id"]
    try:
        eventually(entered.exists, bool)
        resource = details(contender, task, "resource")["retirement"]
        assert resource["state"] == "waiting" and resource["write_released_at"] is None
        assert resource["evidence"]["binding"]["operation_id"] == receipt["operation_id"]
        rejected_followup = contender.call("followup", task_id=task, request_key="competing", instruction="later")
        rejected_close = contender.call("close", task_id=task)
        for rejected in (rejected_followup, rejected_close):
            refused(rejected, "owner_conflict")
        assert db_read(lab, "SELECT count(*) FROM v026_operation") == [(1,)]
        assert not lab.peers.events(provider, connection=2)
    finally:
        release.touch()
    eventually(lambda: db_read(lab, "SELECT state FROM v026_retirement WHERE task_id=?", (task,)),
               lambda rows: rows and rows[0][0] != "waiting")
    final = details(contender, task, "resource")["retirement"]
    assert final == details(owner, task, "resource")["retirement"]
    actual = (rejected_followup.get("retirement"), rejected_close.get("retirement"), final["state"],
              bool(final["write_released_at"]))
    assert actual == (resource, resource, result, True), (actual[0] is not None, actual[1] is not None, *actual[2:])
    assert final["owner_epoch"] == resource["owner_epoch"]
    with closing(State(lab.root)) as state, state.read() as db:
        identity = json.loads(task_row(db, task)["head_json"])["lock_identity"]
        guard = state.try_task_lock(task, identity)
        assert guard is not None
    guard.close()


def test_dsh_cold_close_claim_exposes_waiting_then_replays_one_action(lab):
    session = native_session("dsh", "cold-close-claim")
    plan_acp(lab, "dsh", "original", session=session)
    origin = connect(lab)
    receipt = accepted(origin.dispatch("dsh", instruction="original"), "dsh")
    task = receipt["task_id"]
    settled(origin, task)
    previous = retired(lab, origin, task)["retirement"]
    entered, release = lab.directory / "lock-claimed", lab.directory / "allow-takeover"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.controller import Controller

        takeover = Controller.takeover
        entered, release = Path({str(entered)!r}), Path({str(release)!r})

        def pause(self):
            self.guard.verify()
            entered.write_text(self.service.instance_id)
            deadline = monotonic() + 10
            while not release.exists() and monotonic() < deadline:
                sleep(0.01)
            assert release.exists()
            return takeover(self)

        Controller.takeover = pause
    """)
    closer, contender = connect(lab, env=env), connect(lab)
    plan_acp_resume(lab, "dsh", session, [
        native_recv("session/close", {"sessionId": session}, capture_id="close"),
        {"gate": "native-close-pending"}, native_result("close"),
    ])
    rpc = closer.begin_call("close", task_id=task)
    follow = {"task_id": task, "request_key": "competing", "instruction": "later"}
    try:
        recovery_id = eventually(lambda: entered.read_text() if entered.exists() else "", bool)
        early_close = contender.call("close", task_id=task)
        early_followup = contender.call("followup", **follow)
        assert db_read(lab, "SELECT count(*) FROM v026_task_close") == [(0,)]
        assert not lab.peers.events("dsh", connection=2)
    finally:
        release.touch()

    admitted = closer.receive_call(rpc)
    lab.peers.wait_gate("dsh", "native-close-pending", connection=2)
    pending = contender.call("close", task_id=task)
    assert admitted["task_closed"] and pending["native_close"] == "pending"
    assert pending["replayed"] and pending["action_id"] == admitted["action_id"]
    lab.peers.release("dsh", "native-close-pending", connection=2)
    completed = eventually(lambda: contender.call("close", task_id=task), lambda view: view["native_close"] == "closed")
    assert completed["task_closed"] and completed["action_id"] == admitted["action_id"]
    assert len(lab.peers.received("dsh", connection=2, method="session/resume")) == 1
    assert len(lab.peers.received("dsh", connection=2, method="session/close")) == 1
    assert not lab.peers.received("dsh", connection=2, method="session/prompt")
    for reply in (early_close, early_followup):
        refused(reply, "recovery_unavailable")
        assert reply["reason"] == "recovery_in_progress"
        assert reply["recovery"] == {"state": "in_progress", "reason": "recovery_in_progress",
                                     "owner_id": recovery_id}
        assert reply["retirement"] == previous


@pytest.mark.parametrize("on_error", ("ABORT", "ROLLBACK"))
def test_codex_lock_release_survives_a_resource_event_insert_failure(lab, on_error):
    hit, released = lab.directory / "retirement-insert", lab.directory / "retirement-released"
    env = child_probe(lab, f"""
        from pathlib import Path
        from chancery.tasks import TaskService, codex_controller

        event = codex_controller.codex_event
        release = TaskService.released
        hit, released = Path({str(hit)!r}), Path({str(released)!r})

        def fail_insert(db, task, facts, **kwargs):
            if facts["kind"] != "native_retirement" or hit.exists():
                return event(db, task, facts, **kwargs)
            db.execute('''
                CREATE TEMP TRIGGER fail_retirement BEFORE INSERT ON codex_evidence_record
                WHEN NEW.kind='native_retirement'
                BEGIN
                    SELECT RAISE({on_error}, 'synthetic retirement insert failure');
                END
            ''')
            try:
                return event(db, task, facts, **kwargs)
            finally:
                hit.touch()
                db.execute("DROP TRIGGER IF EXISTS fail_retirement")

        def witness_release(self, controller):
            result = release(self, controller)
            if hit.exists():
                released.touch()
            return result

        codex_controller.codex_event = fail_insert
        TaskService.released = witness_release
    """)
    reader = connect(lab, codex=True)
    owner = connect(lab, codex=True, env=env)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab)])
    receipt = accepted(owner.dispatch("codex"), "codex")
    task = receipt["task_id"]
    head = settled(owner, task, stop="completed")
    eventually(released.exists, bool)
    assert hit.exists()
    # Prove that another service can acquire the original lock independently of SQLite.
    with closing(State(lab.root)) as state, state.read() as db:
        identity = json.loads(task_row(db, task)["head_json"])["lock_identity"]
        guard = state.try_task_lock(task, identity)
        assert guard is not None
        with closing(guard):
            guard.verify()
            proof = details(reader, task, "resource")["retirement"]
    assert (proof["state"], bool(proof["write_released_at"])) == ("unconfirmed", True), proof
    assert proof["owner_epoch"] == 1
    assert proof["evidence"]["binding"]["operation_id"] == receipt["operation_id"]
    assert proof["evidence"]["binding"]["turn_id"] == head["turn_id"]
    assert proof["write_released_at"] <= proof["evidence"]["observed_at"]
    assert proof["evidence"]["source_ref"] is None
    assert proof["evidence"]["reason"] == "native_resource_evidence_unavailable"
    assert db_read(lab, "SELECT owner_id FROM codex_task WHERE task_id=?", (task,)) == [(None,)]
    assert db_read(lab, "SELECT count(*) FROM codex_evidence WHERE task_id=? AND kind='native_retirement'", (task,)) == [(0,)]
    assert len(lab.peers.received("codex", method="turn/start")) == 1


def test_acp_lock_release_survives_a_resource_evidence_write_failure(lab):
    reader = connect(lab)
    with closing(State(lab.root)) as state, state.write() as db:
        db.execute("""
            CREATE TRIGGER fail_resource_evidence BEFORE UPDATE OF facts_json ON attachment
            WHEN NEW.owner_epoch IN (1,2) AND json_type(NEW.facts_json,'$.retirement')='object'
            BEGIN
                SELECT RAISE(ABORT,'synthetic resource evidence write failure');
            END
        """)

    session = native_session("kimi", "separate-lock-evidence")
    plan_acp(lab, "kimi", "original", session=session)
    for epoch in (2, 3):
        plan_acp_resume(lab, "kimi", session, [
            prompt(session, f"second-{epoch}", "same session"),
            native_result(f"second-{epoch}", stopReason="end_turn"),
        ], connection=epoch)

    receipts = []
    for epoch in (1, 2, 3):
        mcp = connect(lab)
        if epoch == 1:
            first = accepted(mcp.dispatch("kimi", instruction="original"), "kimi")
            task = first["task_id"]
            reference = first
        else:
            reference = accepted(mcp.call("followup", task_id=task, request_key=f"epoch-{epoch}",
                                          instruction="same session"), "kimi")
        head = settled(mcp, task)
        assert head["operation_id"] == reference["operation_id"]
        assert mcp.close() == 0

        # Check the physical lock independently from any resource receipt.
        with closing(State(lab.root)) as state, state.read() as db:
            identity = json.loads(task_row(db, task)["head_json"])["lock_identity"]
            guard = state.try_task_lock(task, identity)
            assert guard is not None
            with closing(guard):
                guard.verify()
        proof = details(reader, task, "resource")["retirement"]
        assert proof["owner_epoch"] == epoch
        assert proof["evidence"]["binding"]["operation_id"] == reference["operation_id"]
        receipts.append(proof)

    actual = [(proof["state"], bool(proof["write_released_at"])) for proof in receipts]
    assert actual == [("unconfirmed", True), ("unconfirmed", True), ("closed", True)], actual
    for proof in receipts[:2]:
        assert proof["write_released_at"] <= proof["evidence"]["observed_at"]
        assert proof["evidence"]["source_ref"] is None
        assert proof["evidence"]["reason"] == "native_resource_evidence_unavailable"
    assert db_read(lab, """
        SELECT owner_epoch,state,write_released_at FROM v026_retirement WHERE task_id=? ORDER BY owner_epoch
    """, (task,)) == [(proof["owner_epoch"], proof["state"], proof["write_released_at"]) for proof in receipts]
    for epoch in (2, 3):
        [load] = lab.peers.received("kimi", connection=epoch, method="session/load")
        assert load["params"]["sessionId"] == session
        assert not lab.peers.received("kimi", connection=epoch, method="session/new")
        assert len(lab.peers.received("kimi", connection=epoch, method="session/prompt")) == 1


def test_dsh_business_failure_publishes_the_bound_cause_on_reads_and_watch(lab, monkeypatch):
    answer = "offline reply before the native error"
    session = plan_acp(lab, "dsh", USAGE_PROMPT, answer=answer)
    mcp = lab.serve(client_name="kimi-code")
    receipt = accepted(mcp.dispatch("dsh", instruction=USAGE_PROMPT), "dsh")
    task = receipt["task_id"]
    before = settled(mcp, task)
    assert before["business_outcome"]["state"] == "unknown" and "diagnostic" not in before
    turn = before["turn_id"]

    argv = _watch_argv(receipt)
    env = _watch_env("kimi", "original-kimi-session")

    def read_frame():
        watch = lab.cli(*argv[1:], env=env)
        assert watch.returncode == 0, watch.stderr
        return json.loads(watch.stdout)

    early_frame = read_frame()
    assert early_frame["event"] == "completed" and early_frame["business_state"] == "unknown"
    assert "diagnostics" not in early_frame

    home = Path(lab.env["DSH_HOME"])
    staging = lab.directory / "staged-dsh"
    with monkeypatch.context() as patch:
        patch.setitem(lab.env, "DSH_HOME", str(staging))
        publish_native_usage(lab, "dsh", session)
    [path] = (staging / "sessions").glob("*/*/session.v4.jsonl")
    lines = [json.loads(line) for line in path.read_text().splitlines()]
    [(line_number, terminal)] = [(i, line) for i, line in enumerate(lines, 1) if line.get("type") == "turn/end"]
    terminal["data"]["reason"]["kind"] = "error"
    path.write_text("".join(json.dumps(line) + "\n" for line in lines))
    relative = path.relative_to(staging)
    target = home / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    path.replace(target)

    def status():
        return mcp.call("status", task_id=task, since_revision=before["revision"])

    after = eventually(status, lambda row: row.get("business_outcome", {}).get("state") == "failed", timeout=8)
    cause = "bound_native_turn_error"
    reference = f"{relative.as_posix()}#line={line_number}"
    proof = {"code": cause, "native_record_ref": reference}
    assert after["business_outcome"] == {"state": "failed", "reason": cause}
    assert after["state"] == before["state"] == "prompt_ended"
    assert after["terminal_kind"] == before["terminal_kind"] == "native_stop"

    frame = read_frame()
    identity = {key: after[key] for key in ("task_id", "operation_id", "turn_id")}
    assert frame["event"] == "failed" and frame["business_state"] == "failed" and frame["ref"] == identity
    diagnostics = [{"severity": "error", "code": cause, "count": 1}]
    assert (after.get("diagnostic"), frame.get("diagnostics")) == (
        {**proof, "origin": cause, "operation_id": receipt["operation_id"], "turn_id": turn},
        diagnostics,
    )
    notice = mcp.call("wait", **frame["read"]["arguments"])
    assert notice["event"] == "failed" and notice["ref"] == identity and notice["diagnostics"] == diagnostics
    early_notice = mcp.call("wait", **early_frame["read"]["arguments"])
    assert early_notice["superseded"] and early_notice["ref"] == identity
    assert early_notice["business_state"] == "failed" and early_notice["diagnostics"] == diagnostics

    single = mcp.call("wait", task_id=task, since_revision=before["revision"], seconds=0)
    [batch] = mcp.call("wait", tasks=[identity], seconds=0)["completed"]
    [listed] = mcp.call("tasks")["tasks"]
    [record] = details(mcp, task, "diagnostics")["diagnostics"]
    for view in (single, batch, listed, record):
        assert view["diagnostic"] == after["diagnostic"]
    [original] = details(mcp, task, "turns", turn_id=turn)["turns"]
    page, body = pages(mcp, "result", task_id=task, turn_id=turn)
    assert page["business_outcome"] == after["business_outcome"] and body == answer
    assert original["diagnostic"] == page["diagnostic"] == proof
    replay = mcp.dispatch("dsh", instruction=USAGE_PROMPT)
    assert replay["replayed"] and replay["diagnostic"] == after["diagnostic"]
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1


DIAGNOSTIC_MARKER = "synthetic-diagnostic-marker"


def test_agy_diagnostic_counters_are_public_during_running_and_after_retirement(lab, enable_agy):
    session = native_session("agy", "diagnostic")
    note = f"offline diagnostic {DIAGNOSTIC_MARKER}\n"
    lab.peers.plan("agy", [
        *agy_start(lab, session), prompt(session, "original"),
        {"stderr": note}, {"gate": "diagnostic-read"}, native_result("original", stopReason="end_turn"),
    ])
    mcp = connect(lab, env={"GEMINI_API_KEY": DIAGNOSTIC_MARKER})
    task = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")["task_id"]
    lab.peers.wait_gate("agy", "diagnostic-read")
    current = eventually(lambda: details(mcp, task, "stderr"), lambda view: view.get("bytes_received", 0) >= len(note))
    assert current.get("tail", "") == "", "raw stderr appeared while running"
    assert current["bytes_received"] == current["bytes_dropped"] == len(note)
    lab.peers.release("agy", "diagnostic-read")
    settled(mcp, task)
    retired(lab, mcp, task)
    stored = details(mcp, task, "stderr")
    assert stored.get("tail", "") == ""
    assert stored["bytes_received"] == stored["bytes_dropped"] == len(note)


def test_agy_startup_suppression_persists_only_diagnostic_counters(lab, enable_agy):
    note = f"offline startup diagnostic {DIAGNOSTIC_MARKER}\n"
    entered, release = lab.directory / "skip-saved", lab.directory / "allow-cleanup"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.controller import Controller

        cleanup = Controller._cleanup
        entered, release = Path({str(entered)!r}), Path({str(release)!r})

        def pause(self, failure):
            entered.touch()
            deadline = monotonic() + 10
            while not release.exists() and monotonic() < deadline:
                sleep(0.01)
            cleanup(self, failure)

        Controller._cleanup = pause
    """)
    lab.peers.plan("agy", [
        {"recv": {"method": "initialize"}},
        {"stderr": note}, {"gate": "initialize-paused"},
    ])
    owner = connect(lab, env=env | {"GEMINI_API_KEY": DIAGNOSTIC_MARKER})
    reader = connect(lab)
    task = accepted(owner.dispatch("agy", model="gemini-4-neon"), "agy")["task_id"]
    lab.peers.wait_gate("agy", "initialize-paused")
    eventually(lambda: details(owner, task, "stderr"), lambda view: view.get("bytes_received", 0) >= len(note))
    try:
        closing_reply = owner.call("close", task_id=task)
        assert closing_reply.get("task_closed") is True and closing_reply.get("action_id"), closing_reply
        eventually(entered.exists, bool)
        [stored] = db_read(lab, "SELECT json_extract(head_json,'$.stderr') FROM task WHERE task_id=?", (task,))
        assert json.loads(stored[0]).get("tail", "") == "", "raw stderr was persisted during startup suppression"
        assert details(reader, task, "stderr").get("tail", "") == ""
        assert not details(reader, task, "resource")["stderr"].get("tail")
        assert not lab.peers.received("agy", method="session/prompt")
    finally:
        release.touch()


def test_agy_reads_do_not_expose_a_legacy_saved_stderr_tail(lab, enable_agy):
    session = native_session("agy", "saved-diagnostic")
    lab.peers.plan("agy", [
        *agy_start(lab, session), prompt(session, "original"), native_result("original", stopReason="end_turn"),
    ])
    mcp = connect(lab)
    task = accepted(mcp.dispatch("agy", model="gemini-4-neon"), "agy")["task_id"]
    settled(mcp, task)
    retired(lab, mcp, task)
    with closing(State(lab.root)) as state, state.write() as db:
        update_task_head(db, task, stderr={"tail": DIAGNOSTIC_MARKER, "bytes_received": len(DIAGNOSTIC_MARKER)})
    assert details(mcp, task, "stderr").get("tail", "") == "", "legacy stderr appeared in the stderr view"
    assert not details(mcp, task, "resource")["stderr"].get("tail")


def test_followup_unresolved_tier_keeps_the_original_reference_and_selected_values(lab):
    settings = {"model": "gpt-6.2-sol", "reasoning_effort": "high"}
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab)])
    mcp = connect(lab, codex=True)
    first, _ = begin_codex(mcp, lab, **settings)
    task = first["task_id"]
    head = settled(mcp, task, stop="completed")
    retired(lab, mcp, task)
    write_policy(lab.root, b"""
schema=1
[delegation]
allow = [
    {provider="codex", model="gpt-6.2-sol", effort="high", service_tier="standard"},
    {provider="codex", model="gpt-6.2-sol", effort="high", service_tier="fast"},
]
""")
    reply = mcp.call("followup", task_id=task, request_key="tier-unknown", instruction="Continue", **settings)
    assert reply["code"] == "delegation_unresolved" and reply["missing_fields"] == ["service_tier"]
    assert reply["selected"] == settings and reply["this_call_may_have_sent"] is False
    assert "保留已选模型和强度" in reply["message"] and "显式选获准组合" not in reply["message"]
    original = {key: head[key] for key in ("task_id", "operation_id", "turn_id")}
    assert reply["repair"]["original"] == {"tool": "wait", "arguments": {"tasks": [original], "seconds": 0}}
    assert mcp.call("wait", **reply["repair"]["original"]["arguments"])["completed"][0]["turn_id"] == head["turn_id"]
    assert not lab.peers.events("codex", connection=2)
    assert len(lab.peers.received("codex", method="turn/start")) == 1
