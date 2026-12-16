"""Check write, capacity and resource invariants through MCP and offline peers."""

from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path

import pytest

from chancery.common import dumps
from chancery.hosts import CODEX_CEILING_BYTES
from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state
from chancery.state.policy_file import INITIAL_POLICY
from tests.fixtures.modeb_policy import publish_fixture_policy
from chancery.state.modeb_store import read_turn_config
from tests.unit.test_modeb_cli_inspectors import _reserve
from tests.contract.mcp_cases import (
    accepted, chunk, db_read, details, eventually, native_recv, native_result, native_session, pages, plan_acp_resume,
    prompt, refused, retired, settled,
)
from tests.fixtures.recorded_usage import USAGE_PROMPT, publish_native_usage
from tests.contract.test_v025_admission import WORKSPACE, WORKSPACE_NATIVE, permission_opening, permission_turn
from tests.contract.test_v026_agy_respond import _start as agy_start
from shlex import split as split_command
from tests.contract.v024_cases import connect, plan_acp
from tests.contract.v024_codex_cases import final_turn, opening
from tests.peers.codex_frames import TURN_ID, history_steps, steer_steps, turn_steps
from tests.peers.control import startup_steps
from tests.unit.codex_service_cases import child_probe


INSTRUCTION = "Include synthetic-steer-marker."


def _effective_settings(db, operation):
    row = db.execute("""
        SELECT b.config,b.connection_id,o.selection FROM operation o LEFT JOIN turn b ON b.op=o.id WHERE o.operation_id=?
    """, (operation,)).fetchone()
    return read_turn_config(row["config"], row["selection"], operation, row["connection_id"]).get("effective")


def _active_turn(mcp, receipt):
    return eventually(lambda: mcp.call("status", task_id=receipt["task_id"]),
                      lambda view: view["write_status"] == "written" and not view["prompt_terminal"])


def _assert_drift_refusal(lab, operation, view):
    assert view["write_status"] == "not_written" and view["business_outcome"] == "failed", view
    assert db_read(lab, """
        SELECT json_extract(o.facts,'$.outcome_basis.reason'),a.phase,
               json_extract(a.receipt,'$.attempts[#-1].bytes_written')
        FROM operation o JOIN action a ON a.op=o.id AND a.kind='prompt' WHERE o.operation_id=?
    """, (operation,)) == [("local_configuration_drift", "not_sent", 0)]


def _drift_steps(lab, provider, session, *, resume=False, other_session=False, late=False, previous_rpc=0, attached=False):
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
    connection = 1
    previous_rpc = 0
    if cold:
        plan_acp(lab, provider, "establish baseline", session=session)
        original = accepted(mcp.dispatch(provider, instruction="establish baseline"), provider)
        task = original["task_id"]
        settled(mcp, task)
        retired(lab, mcp, task)
        with closing(open_state(lab.root)) as state, state.read() as db:
            baseline = _effective_settings(db, original["operation_id"])
        assert baseline["reasoning_effort"]["value"] == "high"
        [prompt_call] = lab.peers.received(provider, method="session/prompt")
        previous_rpc = prompt_call["id"]
        connection = 2
    lab.peers.plan(provider, _drift_steps(lab, provider, session, resume=cold, previous_rpc=previous_rpc),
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
    _assert_drift_refusal(lab, operation, view)
    assert not lab.peers.received(provider, connection=connection, method="session/prompt")
    assert db_read(lab, "SELECT c.state,c.basis FROM capacity c JOIN operation o ON c.op=o.id WHERE o.operation_id=?", (operation,)) == [
        ("released", "not_sent"),
    ]
    setup_actions = db_read(lab, """
        SELECT a.phase FROM action a JOIN operation o ON a.op=o.id
        WHERE o.operation_id=? AND a.kind IN ('attach','configure')
    """, (operation,))
    assert setup_actions and all(phase in ("sent", "confirmed") for phase, in setup_actions)
    same = mcp.call(tool, **args)
    assert same["replayed"] and same["operation_id"] == operation
    with closing(open_state(lab.root)) as state, state.read() as db:
        saved = _effective_settings(db, operation)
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
        from chancery.tasks.modeb_controller import ModeBController
        ModeBController._ready_to_retire = lambda self: False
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
    _assert_drift_refusal(lab, next_turn["operation_id"], view)
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1
    assert not lab.peers.events("dsh", connection=2)


def test_acp_rechecks_update_received_after_prompt_intent(lab):
    entered = lab.directory / "prompt-at-transport"
    env = child_probe(lab, f"""
        import json
        from pathlib import Path
        from threading import Event
        from chancery.native.transport import Transport
        from chancery.native.modeb import ACPConnection

        update_received = Event()
        receive, send = ACPConnection._receive, Transport.send

        def observe(self, raw, message, *args):
            receive(self, raw, message, *args)
            if message and message.get("method") == "session/update":
                update_received.set()

        def pause(self, raw, **kwargs):
            if json.loads(raw).get("method") == "session/prompt":
                Path({str(entered)!r}).touch()
                assert update_received.wait(10)
            return send(self, raw, **kwargs)

        ACPConnection._receive, Transport.send = observe, pause
    """)
    session = native_session("dsh", "write-boundary")
    lab.peers.plan("dsh", _drift_steps(lab, "dsh", session, late=True))
    mcp = connect(lab, env=env)
    task = accepted(mcp.dispatch("dsh", reasoning_effort="high"), "dsh")["task_id"]
    eventually(entered.exists, bool)
    lab.peers.release("dsh", "before-setting-update")
    view = eventually(lambda: mcp.call("status", task_id=task),
                      lambda body: body["write_status"] in {"written", "not_written"})
    _assert_drift_refusal(lab, view["operation_id"], view)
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
    with closing(open_state(lab.root)) as state:
        narrowed = STEER_POLICY.replace(
            b'allowed=["native/native","workspace-write/never"]\ndefault="workspace-write/never"',
            b'allowed=["native/native"]\ndefault="native/native"',
        )
        publish_policy(state, narrowed, expected_revision=read_file(state.root).revision, source="policy_edit")


@pytest.mark.parametrize("keep_flag", [False, True], ids=["imported-route", "retained-legacy-flag"])
def test_codex_steer_checks_current_policy_and_replays_original(lab, keep_flag):
    with closing(open_state(lab.root)):
        publish_fixture_policy(lab.root, STEER_POLICY)
    flags = ("--codex-allow-permission", "workspace-write/never") if keep_flag else ()
    mcp = connect(lab, "--route-id", "saved", *flags, codex=True)
    lab.peers.plan("codex", [
        *permission_opening(lab, WORKSPACE, WORKSPACE_NATIVE), *history_steps(lab.workspace),
        *permission_turn(WORKSPACE, WORKSPACE_NATIVE), *steer_steps(INSTRUCTION),
        {"respond_to": {"recv": {"method": "turn/steer"},
                        "send": {"result": {"turnId": TURN_ID}}}},
        {"gate": "after-steer"}, *final_turn(lab),
    ])
    receipt = accepted(mcp.dispatch("codex"), "codex")
    turn = _active_turn(mcp, receipt)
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
    assert len(lab.peers.received("codex", method="turn/steer")) == 1
    assert db_read(lab, "SELECT count(*) FROM action WHERE kind='steer'") == [(1,)]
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
    with closing(open_state(lab.root)):
        publish_fixture_policy(lab.root, STEER_POLICY)
    mcp = connect(lab, "--route-id", "saved", "--codex-allow-permission", "workspace-write/never",
                  codex=True, env=env)
    fallback = steer_steps(INSTRUCTION)[0]
    lab.peers.plan("codex", [
        *permission_opening(lab, WORKSPACE, WORKSPACE_NATIVE), *history_steps(lab.workspace),
        *permission_turn(WORKSPACE, WORKSPACE_NATIVE),
        {"respond_to": {"recv": fallback["recv"], "send": {"result": {}}}}, {"gate": "turn-open"},
    ])
    receipt = accepted(mcp.dispatch("codex"), "codex")
    _active_turn(mcp, receipt)
    lab.peers.wait_gate("codex", "turn-open")
    args = {"task_id": receipt["task_id"], "instruction": INSTRUCTION, "request_key": "gate-correction"}
    rpc = mcp.begin_call("steer", **args)
    try:
        eventually(entered.exists, bool)
        _tighten_steer_policy(lab)
    finally:
        release.touch()
    result = mcp.receive_call(rpc)
    refused(result, "permission_not_allowed")
    assert not lab.peers.received("codex", method="turn/steer")
    refused(mcp.call("steer", **args), "permission_not_allowed")
    assert db_read(lab, "SELECT count(*) FROM action WHERE kind='steer'") == [(0,)]
    lab.peers.release("codex", "turn-open")


def _fill_capacity(lab, count):
    publish_fixture_policy(lab.root, INITIAL_POLICY + f"\n[delegation]\nmax_active={count}\n".encode())
    with open_state(lab.root) as state:
        for index in range(count):
            label = ("sample", "<&`\n界" * 8, "API_KEY=synthetic-label")[index % 3]
            ref = _reserve(state, f"held-{index}", lab.workspace, host="codex", label=label)
            if index == 1:
                with state.write() as tx:
                    tx._db.execute("UPDATE capacity SET state='held_unknown' WHERE op="
                                   "(SELECT id FROM operation WHERE operation_id=?)", (ref.operation_id,))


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
    assert db_read(lab, "SELECT count(*) FROM operation") == [(201,)]
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1


def _claim_available(lab, task):
    with open_state(lab.root) as state:
        claim = state.leases.try_claim(task, "independent-resource-reader")
        if claim is None:
            return False
        with claim:
            lease = state.leases.try_acquire("task", task, claim=claim)
            if lease is None:
                return False
            with lease:
                lease.verify()
                return True


def _retirement_gate(lab, fail, *, unconfirmed=False, auto=False):
    entered, release = lab.directory / "retiring", lab.directory / "finish-retirement"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.native.modeb import ACPConnection
        from chancery.tasks.modeb_controller import _CodexModeB, ModeBController
        from chancery.state.modeb_store import ModeBTransaction

        if {auto!r}:
            ModeBController._ready_to_retire = lambda self: True
        if {fail!r}:
            touch = ModeBTransaction._touch_ref
            def fail_retirement(self, row):
                if self._db.execute("SELECT 1 FROM operation WHERE json_type(facts,'$.retirement')='object'").fetchone():
                    Path({str(lab.directory / "retirement-write-failed")!r}).touch()
                    self._db.execute("INSERT INTO missing_retirement_table VALUES (1)")
                return touch(self, row)
            ModeBTransaction._touch_ref = fail_retirement

        entered, release = Path({str(entered)!r}), Path({str(release)!r})

        def gate(original):
            def shutdown(self):
                entered.touch()
                deadline = monotonic() + 10
                while not release.exists() and monotonic() < deadline:
                    sleep(0.01)
                assert release.exists()
                result = original(self)
                if {unconfirmed!r}:
                    result["resources_released"] = False
                return result
            return shutdown

        ACPConnection.shutdown = gate(ACPConnection.shutdown)
        _CodexModeB.shutdown = gate(_CodexModeB.shutdown)
    """)
    return env, entered, release


@pytest.mark.parametrize("provider", ["dsh", "codex"])
@pytest.mark.parametrize("unconfirmed", [False, True])
def test_original_owner_holds_the_native_task_until_transport_shuts_down(lab, provider, unconfirmed):
    env, entered, release = _retirement_gate(lab, False, unconfirmed=unconfirmed, auto=True)
    owner = connect(lab, env=env, codex=provider == "codex")
    reader = connect(lab, codex=provider == "codex")
    if provider == "codex":
        lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab)])
    else:
        plan_acp(lab, provider, "offline prompt")
    receipt = accepted(owner.dispatch(provider), provider)
    task = receipt["task_id"]
    try:
        before = settled(owner, task, stop="completed" if provider == "codex" else "end_turn")
        eventually(entered.exists, bool)
        assert not _claim_available(lab, task)
        refused(reader.call("followup", task_id=task, request_key="competing", instruction="later"), "owner_conflict")
        refused(reader.call("close", task_id=task), "owner_conflict")
        assert db_read(lab, "SELECT count(*) FROM operation") == [(1,)]
        assert not lab.peers.events(provider, connection=2)
    finally:
        release.touch()
    assert eventually(lambda: _claim_available(lab, task), bool)
    resource = details(reader, task, "resource")
    assert not resource["attached"] and resource["attachment"]["owner_epoch"] == 1
    proof = resource["retirement"]
    assert proof == details(owner, task, "resource")["retirement"]
    assert proof["evidence"]["binding"]["operation_id"] == receipt["operation_id"]
    if unconfirmed:
        assert proof["state"] == "unconfirmed" and not proof["cleanup"]["resources_released"]
    else:
        assert proof["state"] == "closed" and proof["cleanup"]["resources_released"]
    if provider == "codex":
        assert owner.call("close", task_id=task)["task_closed"]
    assert before["turn_id"] == reader.call("status", task_id=task)["turn_id"]


def test_dsh_cold_close_claim_exposes_waiting_then_replays_one_action(lab):
    session = native_session("dsh", "cold-close-claim")
    plan_acp(lab, "dsh", "original", session=session)
    origin = connect(lab)
    task = accepted(origin.dispatch("dsh", instruction="original"), "dsh")["task_id"]
    settled(origin, task)
    assert eventually(lambda: _claim_available(lab, task), bool)
    entered, release = lab.directory / "lock-claimed", lab.directory / "allow-takeover"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.modeb import ModeBTaskService

        original = ModeBTaskService._new_owner
        def pause(self, *args, **kwargs):
            controller = original(self, *args, **kwargs)
            controller.lease.verify()
            Path({str(entered)!r}).touch()
            deadline = monotonic() + 10
            while not Path({str(release)!r}).exists():
                assert monotonic() < deadline
                sleep(.01)
            return controller
        ModeBTaskService._new_owner = pause
    """)
    closer, contender = connect(lab, env=env), connect(lab)
    plan_acp_resume(lab, "dsh", session, [
        native_recv("session/close", {"sessionId": session}, capture_id="close"),
        {"gate": "native-close-pending"}, native_result("close"),
    ])
    rpc = closer.begin_call("close", task_id=task)
    try:
        eventually(entered.exists, bool)
        refused(contender.call("close", task_id=task), "owner_conflict")
        refused(contender.call("followup", task_id=task, request_key="competing", instruction="later"),
                "owner_conflict")
        assert db_read(lab, "SELECT count(*) FROM action WHERE kind='close'") == [(0,)]
        assert not lab.peers.events("dsh", connection=2)
    finally:
        release.touch()
    lab.peers.wait_gate("dsh", "native-close-pending", connection=2)
    try:
        pending = contender.call("close", task_id=task)
        assert pending["replayed"] and pending["native_close"] == "pending"
    finally:
        lab.peers.release("dsh", "native-close-pending", connection=2)
    admitted = closer.receive_call(rpc)
    completed = contender.call("close", task_id=task)
    assert admitted["task_closed"] and completed["task_closed"] and completed["native_close"] == "closed"
    assert completed["replayed"] and not admitted["replayed"]
    assert admitted["action_id"] == pending["action_id"] == completed["action_id"]
    assert len(lab.peers.received("dsh", connection=2, method="session/resume")) == 1
    assert len(lab.peers.received("dsh", connection=2, method="session/close")) == 1
    assert not lab.peers.received("dsh", connection=2, method="session/prompt")


def test_kimi_cold_close_replays_local_close_without_archiving_a_user_session(lab):
    session = native_session("kimi", "cold-close")
    plan_acp(lab, "kimi", "original", session=session)
    origin = connect(lab)
    receipt = accepted(origin.dispatch("kimi", instruction="original"), "kimi")
    task = receipt["task_id"]
    settled(origin, task)
    assert eventually(lambda: _claim_available(lab, task), bool)
    contender = connect(lab)
    first = contender.call("close", task_id=task)
    replay = origin.call("close", task_id=task)
    assert first["task_closed"] and replay["task_closed"] and replay["replayed"]
    assert first["action_id"] is replay["action_id"] is None
    assert first["close_effect"] == replay["close_effect"]
    assert first["native_close"] == "unconfirmed" and first["native_session_closed"] is False
    assert not lab.peers.events("kimi", connection=2)


def test_codex_lock_release_survives_a_resource_evidence_failure(lab):
    env, entered, release = _retirement_gate(lab, True)
    reader = connect(lab, codex=True)
    owner = connect(lab, codex=True, env=env)
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab)])
    task = accepted(owner.dispatch("codex"), "codex")["task_id"]
    settled(owner, task, stop="completed")
    try:
        assert owner.call("close", task_id=task)["task_closed"]
        eventually(entered.exists, bool)
    finally:
        release.touch()
    assert eventually((lab.directory / "retirement-write-failed").exists, bool)
    assert db_read(lab, "SELECT json_type(facts,'$.retirement') FROM operation") == [(None,)]
    assert eventually(lambda: _claim_available(lab, task), bool)
    assert not details(reader, task, "resource")["attached"]
    assert len(lab.peers.received("codex", method="turn/start")) == 1


def test_acp_lock_release_survives_a_resource_evidence_failure(lab):
    env, entered, release = _retirement_gate(lab, True)
    session = native_session("kimi", "separate-lock-evidence")
    plan_acp(lab, "kimi", "original", session=session)
    first = connect(lab, env=env)
    task = accepted(first.dispatch("kimi", instruction="original"), "kimi")["task_id"]
    try:
        settled(first, task)
        eventually(entered.exists, bool)
        assert not _claim_available(lab, task)
    finally:
        release.touch()
    assert eventually((lab.directory / "retirement-write-failed").exists, bool)
    assert db_read(lab, "SELECT json_type(facts,'$.retirement') FROM operation") == [(None,)]
    assert eventually(lambda: _claim_available(lab, task), bool)
    second = connect(lab)
    plan_acp_resume(lab, "kimi", session, [
        prompt(session, "after-shutdown", "continue"),
        native_result("after-shutdown", stopReason="end_turn"),
    ], connection=2)
    resumed = accepted(second.call("followup", task_id=task, request_key="epoch-2", instruction="continue"), "kimi")
    assert settled(second, task)["operation_id"] == resumed["operation_id"]
    assert len(lab.peers.received("kimi", connection=2, method="session/prompt")) == 1


@pytest.mark.parametrize("matching_prompt", [True, False], ids=["bound", "other-prompt"])
def test_dsh_business_failure_publishes_the_bound_cause_on_reads_and_watch(lab, monkeypatch, matching_prompt):
    answer = "offline reply before the native error"
    session = native_session("dsh", "bound-failed-native-turn")
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session),
        prompt(session, "reply"), chunk("dsh", session, answer), native_result("reply", stopReason="end_turn"),
    ])
    env = child_probe(lab, """
        from chancery.usage import modeb
        modeb._RETRY_US = 3_000_000
    """)
    mcp = lab.serve(client_name="kimi-code", env=env)
    receipt = accepted(mcp.dispatch("dsh", instruction=USAGE_PROMPT), "dsh")
    task = receipt["task_id"]
    before = settled(mcp, task)
    assert before["business_outcome"] == "succeeded" and "diagnostic" not in before
    turn = before["turn_id"]

    command = receipt["notification"]["host_action"]["arguments"]["command"].splitlines()[-1]
    argv = split_command(command)
    if argv[0] == "exec":
        argv = argv[1:]
    env = {"KIMI_CODE_SESSION_ID": "original-kimi-session"}

    def read_frame():
        watch = lab.cli(*argv[1:], env=env)
        assert watch.returncode == 0, watch.stderr
        return json.loads(watch.stdout)

    early_frame = read_frame()
    assert early_frame["event"] == "completed" and early_frame["business_outcome"] == "succeeded"
    assert early_frame["ref"] == {key: before[key] for key in ("task_id", "operation_id", "turn_id")}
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
    content = "".join(json.dumps(line) + "\n" for line in lines)
    path.write_text(content if matching_prompt else content.replace(USAGE_PROMPT, "another round"))
    relative = path.relative_to(staging)
    target = home / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    path.replace(target)

    def status():
        return mcp.call("status", task_id=task, since_revision=before["revision"])

    if not matching_prompt:
        eventually(lambda: db_read(lab, "SELECT revision FROM usage_ledger WHERE kind='scan'"),
                   lambda rows: bool(rows) and rows[0][0] >= 3, timeout=9)
        assert mcp.call("status", task_id=task)["business_outcome"] == "succeeded"
        assert not db_read(lab, "SELECT id FROM delivery WHERE event_key='failed'")
        return

    after = eventually(status, lambda row: row.get("business_outcome") == "failed", timeout=8)
    cause = "bound_native_turn_error"
    reference = f"{relative.as_posix()}#line={line_number}"
    proof = {"code": cause, "native_record_ref": reference}
    assert after["business_outcome"] == "failed"
    assert after["state"] == before["state"] == "completed"
    assert after["terminal_kind"] == before["terminal_kind"] == "completed"

    frame = read_frame()
    identity = {key: after[key] for key in ("task_id", "operation_id", "turn_id")}
    assert frame["event"] == "failed" and frame["business_outcome"] == "failed" and frame["ref"] == identity
    diagnostics = [{"severity": "error", "code": cause, "count": 1}]
    assert (after.get("diagnostic"), frame.get("diagnostics")) == (
        {**proof, "origin": cause, "operation_id": receipt["operation_id"], "turn_id": turn},
        diagnostics,
    )
    notice = mcp.call("wait", **frame["read"]["arguments"])
    assert notice["event"] == "failed" and notice["ref"] == identity and notice["diagnostics"] == diagnostics
    early_notice = mcp.call("wait", **early_frame["read"]["arguments"])
    assert early_notice["superseded"] and early_notice["ref"] == identity
    assert early_notice["business_outcome"] == "failed" and early_notice["diagnostics"] == diagnostics

    single = mcp.call("wait", task_id=task, since_revision=before["revision"], seconds=0)
    [batch] = mcp.call("wait", tasks=[identity], seconds=0)["completed"]
    [listed] = mcp.call("tasks")["tasks"]
    record = details(mcp, task, "diagnostics")
    for view in (single, batch, listed, record):
        assert view.get("diagnostic") == after["diagnostic"], view
    [original] = details(mcp, task, "turns", turn_id=turn)
    page, body = pages(mcp, "result", task_id=task, turn_id=turn)
    assert page["business_outcome"] == after["business_outcome"] and body == answer
    assert original["diagnostic"] == page["diagnostic"] == proof
    replay = mcp.dispatch("dsh", instruction=USAGE_PROMPT)
    assert replay["replayed"] and replay["diagnostic"] == after["diagnostic"]
    assert len(lab.peers.received("dsh", method="session/prompt")) == 1


DIAGNOSTIC_MARKER = "synthetic-diagnostic-marker"


def test_agy_diagnostic_counters_are_live_and_retired_stderr_remains_private(lab, enable_agy):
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
    assert stored["observation"] == "retained"
    assert stored["bytes_received"] == stored["bytes_dropped"] == len(note)


def test_agy_startup_and_early_close_keep_stderr_private(lab, enable_agy):
    note = f"offline startup diagnostic {DIAGNOSTIC_MARKER}\n"
    entered, release = lab.directory / "skip-saved", lab.directory / "allow-cleanup"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.native.modeb import ACPConnection

        cleanup = ACPConnection.shutdown
        entered, release = Path({str(entered)!r}), Path({str(release)!r})

        def pause(self):
            entered.touch()
            deadline = monotonic() + 10
            while not release.exists() and monotonic() < deadline:
                sleep(0.01)
            return cleanup(self)

        ACPConnection.shutdown = pause
    """)
    lab.peers.plan("agy", [
        {"recv": {"method": "initialize"}},
        {"stderr": note}, {"gate": "initialize-paused"},
    ])
    owner = connect(lab, env=env | {"GEMINI_API_KEY": DIAGNOSTIC_MARKER})
    reader = connect(lab)
    task = accepted(owner.dispatch("agy", model="gemini-4-neon"), "agy")["task_id"]
    lab.peers.wait_gate("agy", "initialize-paused")
    current = eventually(lambda: details(owner, task, "stderr"), lambda view: view.get("bytes_received", 0) >= len(note))
    assert current["bytes_received"] == current["bytes_dropped"] == len(note)
    assert current.get("tail", "") == ""
    try:
        closing_reply = owner.call("close", task_id=task)
        assert closing_reply.get("task_closed") is True and closing_reply.get("action_id"), closing_reply
        lab.peers.release("agy", "initialize-paused")
        eventually(entered.exists, bool)
        [stored] = db_read(lab, "SELECT json_extract(head,'$.stderr') FROM task WHERE task_id=?", (task,))
        assert json.loads(stored[0] or "{}").get("tail", "") == "", "raw stderr was persisted during startup suppression"
        counters = details(reader, task, "stderr")
        assert counters.get("tail", "") == "" and counters["observation"] == "retained"
        assert counters["bytes_received"] == counters["bytes_dropped"] == len(note)
        assert DIAGNOSTIC_MARKER not in dumps(details(reader, task, "resource"))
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
    with open_state(lab.root) as state, state.write() as tx:
        tx._db.execute("UPDATE task SET head=json_set(head,'$.stderr',json(?)) WHERE task_id=?",
                       (dumps({"tail": DIAGNOSTIC_MARKER, "bytes_received": len(DIAGNOSTIC_MARKER)}), task))
    assert details(mcp, task, "stderr").get("tail", "") == "", "legacy stderr appeared in the stderr view"
    assert DIAGNOSTIC_MARKER not in dumps(details(mcp, task, "resource"))


def test_followup_unresolved_tier_keeps_the_original_reference_and_selected_values(lab):
    settings = {"model": "gpt-6.2-sol", "reasoning_effort": "high"}
    lab.peers.plan("codex", [*opening(lab), *turn_steps(), *final_turn(lab)])
    mcp = connect(lab, codex=True)
    first = accepted(mcp.dispatch("codex", **settings), "codex")
    task = first["task_id"]
    head = settled(mcp, task, stop="completed")
    publish_fixture_policy(lab.root, b"""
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

@pytest.mark.parametrize("race", ["policy", "completed"])
def test_dsh_cold_close_rechecks_after_initial_read(lab, race):
    session = native_session("dsh", "cold-close-recheck")
    plan_acp(lab, "dsh", "original", session=session)
    owner = connect(lab)
    task = accepted(owner.dispatch("dsh", instruction="original"), "dsh")["task_id"]
    settled(owner, task)
    assert eventually(lambda: _claim_available(lab, task), bool)
    entered, release = lab.directory / "close-read", lab.directory / "recheck-close"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.modeb import ModeBTaskService

        claim = ModeBTaskService._new_owner
        def pause(self, *args, **kwargs):
            Path({str(entered)!r}).touch()
            deadline = monotonic() + 10
            while not Path({str(release)!r}).exists():
                assert monotonic() < deadline
                sleep(.01)
            return claim(self, *args, **kwargs)
        ModeBTaskService._new_owner = pause
    """)
    contender = connect(lab, env=env)
    call = contender.begin_call("close", task_id=task)
    try:
        eventually(entered.exists, bool)
        if race == "policy":
            with open_state(lab.root) as state:
                publish_policy(state, INITIAL_POLICY + b'\n[delegation]\ndeny=["dsh"]\n',
                               expected_revision=read_file(lab.root).revision, source="policy_edit")
        else:
            plan_acp_resume(lab, "dsh", session, [
                native_recv("session/close", {"sessionId": session}, capture_id="close"), native_result("close"),
            ])
            won = owner.call("close", task_id=task)
            assert won["native_close"] == "closed"
            assert eventually(lambda: _claim_available(lab, task), bool)
    finally:
        release.touch()
    result = contender.receive_call(call)
    if race == "policy":
        refused(result, "delegation_denied")
        assert not lab.peers.events("dsh", connection=2)
    else:
        assert result["replayed"] and result["task_closed"] and result["native_close"] == "closed"
        assert result["action_id"] == won["action_id"]
        assert len(lab.peers.received("dsh", connection=2, method="session/close")) == 1
        assert not lab.peers.events("dsh", connection=3)
