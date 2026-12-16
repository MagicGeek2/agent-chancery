"""Codex-side execution against the v0.2.6 settings and retirement interfaces."""

from contextlib import closing
import json
from pathlib import Path
import subprocess
import sys

import pytest

from chancery.native.codex.history import Answer, HistoryItem
from chancery.native.codex.resources import CodexProcessTree
from chancery.native.codex.rollout import read_turn_contexts
from chancery.native.process import process_descendants, process_group_identity, process_identity
from chancery.state.generation import open_state as State
from chancery.policy.store import publish_policy, read_file
from contract.mcp_cases import accepted, db_read, details, eventually, retired
from peers.codex_frames import frame, initialize_steps, resume_steps, settings_updated, thread_steps, turn_steps
from tests.contract.test_v026_native_watch import _watch_argv, _watch_env
from unit.codex_service_cases import (
    SECOND_TURN, THREAD_ID, TURN_ID, child_probe, delivered_answer, finish_turn, serve_codex,
)


def rollout_file(home):
    directory = home / "sessions/2026/11/28"
    directory.mkdir(parents=True)
    return directory / f"rollout-2026-11-28T15-32-00-{THREAD_ID}.jsonl"


def write_rollout(path, *samples, thread_id=THREAD_ID):
    rows = [{"type": "session_meta", "payload": {"id": thread_id}}]
    for turn, model, effort, *tiers in samples:
        context = {"turn_id": turn, "model": model, "effort": effort}
        if tiers:
            context["service_tier"] = tiers[0]
        rows.append({"type": "turn_context", "payload": context})
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))


def test_read_context_uses_only_the_bound_original_and_preserves_steps(tmp_path):
    home = tmp_path / "home"
    path = rollout_file(home)
    write_rollout(path, (TURN_ID, "native-a", "high", "priority"), (SECOND_TURN, "other-turn", "low", "ultrafast"),
                  (TURN_ID, "native-b", None), (TURN_ID, "native-b", "high", None))
    result = read_turn_contexts(str(home), str(path), THREAD_ID, TURN_ID)
    assert [(step.line, step.model, step.effort, step.service_tier) for step in result] == [
        (2, "native-a", "high", "priority"), (4, "native-b", None, None), (5, "native-b", "high", "standard"),
    ]
    assert not read_turn_contexts(str(home), str(path), "00000000-0000-7000-8000-000000000099", TURN_ID)
    write_rollout(path, (TURN_ID, "native-a", "high"), thread_id="other-thread")
    assert not read_turn_contexts(str(home), str(path), THREAD_ID, TURN_ID)
    target = tmp_path / path.name
    path.rename(target)
    write_rollout(target, (TURN_ID, "outside", "high"))
    path.symlink_to(target)
    assert not read_turn_contexts(str(home), str(path), THREAD_ID, TURN_ID)


def test_unseparated_answer_preserves_body_and_requires_complete_history():
    items = {
        key: HistoryItem({"id": key, "type": "agentMessage", "phase": "final_answer", "text": value}, {}, False)
        for key, value in (("first", "First paragraph."), ("second", "Second paragraph."))
    }
    answer = Answer()
    for entry in items.values():
        answer.add_item(entry.item, entry.ref)
    resolved = answer.resolve(items, {}, from_start=True)
    assert resolved["text"] == "Second paragraph."
    assert resolved["earlier_final_answers"] == [{"item_id": "first", "native_record_ref": {}, "output_deferred": False}]
    assert answer.unseparated(items, from_start=True) == "First paragraph.\n\nSecond paragraph."
    assert answer.unseparated({"first": items["first"]}, from_start=True) is None
    answer.add_delta({"itemId": "second", "delta": "Conflicting text."})
    assert answer.unseparated(items, from_start=True) is None


def test_resource_grace_observes_a_descendant_after_the_launcher_exits(tmp_path):
    if sys.platform not in {"darwin", "linux"}:
        pytest.skip("requires process birth identities")
    child_code = """
from pathlib import Path
from time import sleep
import sys
while not Path(sys.argv[1]).exists():
    sleep(.01)
sleep(.15)
"""
    launcher_code = """
import subprocess
import sys
child = subprocess.Popen([sys.executable, '-c', sys.argv[1], sys.argv[2]],
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, start_new_session=True)
print(child.pid, flush=True)
sys.stdin.read()
"""
    release = tmp_path / "release"
    with subprocess.Popen([sys.executable, "-c", launcher_code, child_code, str(release)], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, text=True, start_new_session=True) as launcher:
        try:
            child = int(launcher.stdout.readline())
            if (process_group_identity(launcher.pid) is None or process_descendants(launcher.pid) is None
                    or process_identity(child) is None):
                pytest.skip("sandbox cannot witness the test processes' birth identities and parent relation")
            tree = CodexProcessTree(launcher.pid)
            tree.sample()
            assert [entry["pid"] for entry in tree.report()["codex_child_processes"]] == [child]
            launcher.stdin.close()
            assert launcher.wait(timeout=2) == 0
            assert tree.report()["process_tree_exit"] == "alive"
        finally:
            release.touch()
        assert tree.wait_for_exit(1)["process_tree_exit"] == "exited"


def read_steps(lab, model, effort, path, label):
    result = frame("thread-start-result", workspace=lab.workspace)["result"]["thread"]
    result.update({"model": model, "reasoningEffort": effort, "path": str(path)})
    return [
        {"recv": {"method": "thread/read", "params": {"threadId": THREAD_ID, "includeTurns": False}},
         "capture_id": label},
        {"send": {"result": {"thread": result}}, "reply_to": label},
    ]


def managed_environment(lab, log, *, service_tier=None, failure_gate=None):
    return child_probe(lab, f"""
        import json
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.tasks.codex import CodexDriver
        from chancery.tasks.modeb import ModeBTaskService
        from chancery.tasks.modeb_controller import ModeBController

        path = Path({str(log)!r})
        open_thread = CodexDriver.open
        verify = CodexDriver.verify_settings
        select = ModeBTaskService._selection
        not_sent = ModeBController._not_sent

        def record(binding, method, updates, states, ref):
            rows = [dict(operation_id=binding.operation_id, method=method, field=field,
                         state=states[field], reference=ref) for field in updates]
            with path.open("a") as out:
                out.write("".join(json.dumps(row) + "\\n" for row in rows))

        def capture_open(self, binding, **kwargs):
            def observe(method, requested, state, ref):
                record(binding, method, {{"service_tier": requested}}, {{"service_tier": state}}, ref)
            return open_thread(self, binding, **(kwargs | {{"record_setting_effect": observe}}))

        def capture_verify(self, binding, wanted, callback):
            def observe(updates, states, ref):
                record(binding, "thread/settings/update", updates, states, ref)
                return callback(updates, states, ref)
            return verify(self, binding, wanted, observe)

        def with_tier(self, policy, provider, **options):
            selection = select(self, policy, provider, **options)
            if provider == "codex" and (tier := {service_tier!r}) is not None:
                selection["settings"]["resolved"]["service_tier"] = tier
            return selection

        def publish_first(self, ref, reason, audit, error):
            result = not_sent(self, ref, reason, audit, error)
            if (gate := {str(failure_gate) if failure_gate is not None else ''!r}) and reason == "permission_not_applied":
                path = Path(gate)
                path.with_suffix(".ready").touch()
                deadline = monotonic() + 10
                while not path.exists() and monotonic() < deadline:
                    sleep(0.01)
                assert path.exists()
            return result

        CodexDriver.open = capture_open
        CodexDriver.verify_settings = capture_verify
        ModeBTaskService._selection = with_tier
        ModeBController._not_sent = publish_first
    """)


def _effects(log, operation):
    return [row for row in map(json.loads, log.read_text().splitlines()) if row["operation_id"] == operation]


@pytest.mark.parametrize("tier,wire", [(None, None), ("standard", "default"), ("priority", "priority")])
def test_managed_codex_retires_then_cold_changes_settings_without_replaying_the_rpc(lab, tier, wire):
    home = Path(lab.env["CODEX_HOME"])
    path = rollout_file(home)
    tier_frame = {"serviceTier": wire} if tier is not None else {}
    omit_tier = () if tier_frame else ("serviceTier",)
    sample = (wire,) if tier is not None else ()
    write_rollout(path, (TURN_ID, "model-a", "low", *sample), (SECOND_TURN, "model-b", "high", *sample))
    init = initialize_steps()
    init[1]["send"]["result"]["codexHome"] = str(home)
    one, two = "same original thread", "same original thread after cold resume"
    lab.peers.plan("codex", [
        *init, *thread_steps(lab.workspace, params=tier_frame, settings=tier_frame, omit_settings=omit_tier),
        *read_steps(lab, "model-a", "low", path, "first-setup"),
        *turn_steps(params={"model": "model-a", "effort": "low"}, params_absent=("serviceTier", "serviceTierForTurn")),
        *read_steps(lab, "model-a", "low", path, "first-observed"),
        *finish_turn(lab, one), {"gate": "retire-first"}, {"exit": 0},
    ])
    resume = resume_steps(lab.workspace, settings=tier_frame, omit_settings=omit_tier)
    resume[0]["recv"]["params"].update(tier_frame)
    lab.peers.plan("codex", [
        *init, *resume,
        *read_steps(lab, "model-a", "low", path, "cold-before"),
        {"recv": {"method": "thread/settings/update", "params": {
            "threadId": THREAD_ID, "model": "model-b", "effort": "high", **tier_frame,
        }}, "capture_id": "change"},
        {"send": {"result": {}}, "reply_to": "change"},
        *read_steps(lab, "model-b", "high", path, "cold-after"),
        *([settings_updated(lab.workspace, model="model-b", effort="high", **tier_frame)] if tier_frame else []),
        *turn_steps(turn_id=SECOND_TURN, params={"model": "model-b", "effort": "high"},
                    params_absent=("serviceTier", "serviceTierForTurn")),
        *read_steps(lab, "model-b", "high", path, "second-observed"),
        {"send": {"method": "model/rerouted", "params": {"threadId": THREAD_ID, "turnId": SECOND_TURN,
                   "fromModel": "model-b", "toModel": "server-b", "reason": "providerChanged"}}},
        *finish_turn(lab, two, turn_id=SECOND_TURN), {"gate": "retire-second"}, {"exit": 0},
    ], connection=2)
    log = lab.directory / "managed-evidence.jsonl"

    mcp = serve_codex(lab, env=managed_environment(lab, log, service_tier=tier))
    first = delivered_answer(mcp, accepted(mcp.dispatch("codex", model="model-a", reasoning_effort="low"), "codex"), one)
    lab.peers.release("codex", "retire-first")
    retirement = retired(lab, mcp, first["task_id"])["retirement"]
    assert retirement["state"] == "closed" and retirement["cleanup"]["resources_released"]
    config = details(mcp, first["task_id"], "configuration", turn_id=first["turn_id"])
    assert config["effective"]["model"]["level"] == "native_turn_config"
    assert config["thread_settings"]["reasoning_effort"]["value"] == "low"
    if tier is not None:
        assert config["requested"]["resolved"]["service_tier"] == tier
        assert config["effective"]["service_tier"]["value"] == tier
        session = config["thread_settings"]["service_tier"]
        assert (session["source"], session["level"]) == ("thread/start", "server_reported")
        assert session["native_ref"]["operation_id"] == first["operation_id"]
    else:
        assert "service_tier" not in config["effective"]
    first_usage = details(mcp, first["task_id"], "usage", turn_id=first["turn_id"])
    assert first_usage["business_outcome"] == "succeeded" and first_usage["state"] == "pending"

    args = {"task_id": first["task_id"], "instruction": "Continue", "request_key": "cold-settings",
            "model": "model-b", "reasoning_effort": "high"}
    cold = accepted(mcp.call("followup", **args), "codex")
    second = delivered_answer(mcp, cold, two, native_turn=SECOND_TURN)
    lab.peers.release("codex", "retire-second", connection=2)
    retirement = retired(lab, mcp, first["task_id"], epoch=2)["retirement"]
    assert retirement["state"] == "closed"
    config = details(mcp, first["task_id"], "configuration", turn_id=second["turn_id"])
    assert config["requested"]["resolved"]["model"] == config["thread_settings"]["model"]["value"] == "model-b"
    assert config["effective"]["model"]["level"] == "unknown"
    steps = config["effective"]["steps"]
    assert [step["fields"]["model"]["level"] for step in steps] == ["native_turn_config", "server_reported"]
    assert "reasoning_effort" not in steps[1]["fields"]
    assert config["thread_settings"]["reasoning_effort"]["value"] == "high"
    assert "service_tier" not in config["effective"]
    if tier is not None:
        assert config["requested"]["resolved"]["service_tier"] == tier
        assert config["thread_settings"]["service_tier"]["value"] == tier
        assert config["thread_settings"]["service_tier"]["source"] == "thread/settings/updated"
        assert steps[0]["fields"]["service_tier"]["value"] == tier
    effects = _effects(log, cold["operation_id"])
    pairs = {}
    for effect in effects:
        pairs.setdefault((effect["method"], effect["field"]), []).append(effect["state"])
    assert len(pairs) == (2 if tier is None else 4)
    assert all(pair == ["attempting", "applied"] for pair in pairs.values())

    repeat = mcp.call("followup", **args)
    assert repeat["replayed"] and repeat["operation_id"] == second["operation_id"]
    assert lab.peers.received("codex", method="thread/resume", connection=2)
    assert len(lab.peers.received("codex", method="thread/settings/update", connection=2)) == 1
    assert len(lab.peers.received("codex", method="turn/start", connection=2)) == 1
    assert not lab.peers.events("codex", connection=3)


@pytest.mark.parametrize("readback,diagnostic,effect", [
    ({"serviceTier": "priority"}, "native_settings_mismatch", "not_applied"),
    ({}, "native_settings_unavailable", "unconfirmed"),
])
def test_managed_codex_does_not_send_with_unproven_service_tier(lab, readback, diagnostic, effect):
    log = lab.directory / "managed-evidence.jsonl"
    path = rollout_file(Path(lab.env["CODEX_HOME"]))
    notice = settings_updated(lab.workspace, model="model-a", effort="low", **readback)
    if not readback:
        notice["send"]["params"]["threadSettings"].pop("serviceTier", None)
    lab.peers.plan("codex", [
        *initialize_steps(),
        *thread_steps(lab.workspace, params={"serviceTier": "default"}, settings={"serviceTier": "priority"}),
        *read_steps(lab, "model-a", "low", path, "setup"),
        {"recv": {"method": "thread/settings/update", "params": {
            "threadId": THREAD_ID, "model": "model-a", "effort": "low", "serviceTier": "default",
        }}, "capture_id": "update"},
        {"send": {"result": {}}, "reply_to": "update"},
        settings_updated(lab.workspace, thread_id="different-thread", serviceTier="default"),
        notice,
        *read_steps(lab, "model-a", "low", path, "updated"),
    ])
    mcp = serve_codex(lab, env=managed_environment(lab, log, service_tier="standard"))
    receipt = accepted(mcp.dispatch("codex"), "codex")
    head = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]), lambda value: value["state"] == "failed")
    assert head["diagnostic"]["code"] == diagnostic
    assert head["write_status"] == "not_written"
    assert not lab.peers.received("codex", method="turn/start")
    effects = _effects(log, receipt["operation_id"])
    assert [entry["state"] for entry in effects] == ["attempting", "not_applied", "attempting", effect]


@pytest.mark.parametrize("native_mismatch", (False, True))
def test_managed_prompt_uses_policy_admission_and_still_fences_native_permission_mismatch(lab, native_mismatch):
    policy = {"type": "workspaceWrite", "networkAccess": True}
    with closing(State(lab.root)) as store:
        revision = publish_policy(store, b"""schema = 1
[permissions.codex]
allowed = ["workspace-write+network/never"]
default = "workspace-write+network/never"
[defaults.codex]
model = "model-a"
effort = "low"
""", expected_revision=read_file(lab.root).revision, source="policy_edit").revision
    log = lab.directory / "managed-evidence.jsonl"
    path = rollout_file(Path(lab.env["CODEX_HOME"]))
    write_rollout(path, (TURN_ID, "model-a", "low"))
    initialize = initialize_steps()
    initialize[1]["send"]["result"]["codexHome"] = lab.env["CODEX_HOME"]
    steps = [
        *initialize,
        *thread_steps(lab.workspace, params={
            "sandbox": "workspace-write", "approvalPolicy": "never",
            "config": {"sandbox_workspace_write": {"network_access": True}},
        }, settings={"sandbox": {**policy, "networkAccess": not native_mismatch}, "approvalPolicy": "never"}),
        *read_steps(lab, "model-a", "low", path, "policy-setup"),
    ]
    if not native_mismatch:
        steps += [
            *turn_steps(params={"model": "model-a", "effort": "low", "sandboxPolicy": policy, "approvalPolicy": "never"}),
            *read_steps(lab, "model-a", "low", path, "policy-observed"),
            *finish_turn(lab),
        ]
    lab.peers.plan("codex", steps)
    gate = lab.directory / "release-failure" if native_mismatch else None
    env = managed_environment(lab, log, failure_gate=gate)
    mcp = serve_codex(lab, client_name="dsh-mcp-client", env=env)
    receipt = accepted(mcp.dispatch("codex"), "codex")
    assert receipt["policy_revision"] == revision
    if native_mismatch:
        try:
            eventually(gate.with_suffix(".ready").exists, bool)
            task = receipt["task_id"]
            held = mcp.call("status", task_id=task)
            assert held["state"] == "failed"
            assert held["diagnostic"]["code"] == "permission_not_applied"
            assert held["write_status"] == "not_written"
            assert db_read(lab, """
                SELECT o.business,json_extract(o.facts,'$.outcome_basis.reason')
                FROM operation o WHERE o.operation_id=?
            """, (receipt["operation_id"],)) == [("failed", "permission_not_applied")]
            assert mcp.call("wait", task_id=task, seconds=0)["diagnostic"] == held["diagnostic"]
            [item] = mcp.call("wait", tasks=[{"task_id": task, "operation_id": receipt["operation_id"]}],
                              seconds=0)["completed"]
            assert item["diagnostic"] == held["diagnostic"]
            page = mcp.call("result", task_id=task)
            assert page["state"] == "failed" and page["write_status"] == "not_written"
            original = details(mcp, task, "diagnostics")
            assert original["diagnostic"] == held["diagnostic"]
            [listed] = mcp.call("tasks")["tasks"]
            assert listed["diagnostic"] == held["diagnostic"]
            replay = mcp.dispatch("codex")
            assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
            assert replay["diagnostic"] == held["diagnostic"]
            event = lab.cli(*_watch_argv(receipt)[1:], env=_watch_env("dsh", "f24-dsh"))
            assert event.returncode == 0, event.stderr
            notice = json.loads(event.stdout)
            assert notice["event"] == "start_failed" and notice["state"] == "failed"
            assert [row["code"] for row in notice["diagnostics"]] == ["permission_not_applied"]
            assert notice["ref"]["operation_id"] == receipt["operation_id"]
            assert mcp.call("wait", **notice["read"]["arguments"])["diagnostics"] == notice["diagnostics"]
        finally:
            gate.touch()
        head = eventually(lambda: mcp.call("status", task_id=receipt["task_id"]), lambda value: value["state"] == "failed")
        assert head["diagnostic"]["code"] == "permission_not_applied"
        assert head["write_status"] == "not_written"
        assert not lab.peers.received("codex", method="turn/start")
        assert head["diagnostic"] == held["diagnostic"]
    else:
        from peers.codex_frames import FINAL_TEXT
        delivered_answer(mcp, receipt, FINAL_TEXT)
        assert len(lab.peers.received("codex", method="turn/start")) == 1


@pytest.mark.parametrize(("failure", "code"), [
    ("invalid-initialize", "native_protocol_unsupported"), ("launch-without-frame", "native_process_start_failed"),
])
def test_codex_setup_diagnosis_waits_for_the_failed_outcome(lab, failure, code):
    reached, release = lab.directory / "initialize-evidence", lab.directory / "release-initialize"
    env = child_probe(lab, f"""
        from pathlib import Path
        from time import monotonic, sleep
        from chancery.native.transport import Transport
        from chancery.tasks.modeb_controller import ModeBController

        reached, release = Path({str(reached)!r}), Path({str(release)!r})
        emit = ModeBController.codex_event

        if {failure == "launch-without-frame"!r}:
            start = Transport.start

            def fail_launch(self):
                self.argv[0] = {str(lab.directory / "missing-native-program")!r}
                return start(self)

            Transport.start = fail_launch

        def pause_after_evidence(self, event):
            ref = emit(self, event)
            if event["kind"] == "diagnostic" and event.get("method") == "initialize":
                reached.touch()
                deadline = monotonic() + 10
                while not release.exists() and monotonic() < deadline:
                    sleep(0.01)
                assert release.exists()
            return ref

        ModeBController.codex_event = pause_after_evidence
    """)
    if failure == "invalid-initialize":
        initialize = initialize_steps()[0]
        lab.peers.plan("codex", [initialize, {
            "send": {"result": {"userAgent": None}}, "reply_to": initialize["capture_id"],
        }])
    mcp = serve_codex(lab, env=env)
    task = accepted(mcp.dispatch("codex"), "codex")["task_id"]
    try:
        eventually(reached.exists, bool)
        held = mcp.call("status", task_id=task)
        assert held["state"] != "failed" and "diagnostic" not in held
        pending = mcp.call("result", task_id=task, section="resource")
        assert pending["state"] != "failed" and "diagnostic" not in pending
        assert not json.loads(pending["text"])["attached"]
    finally:
        release.touch()
    failed = eventually(lambda: mcp.call("wait", task_id=task, seconds=0.05), lambda body: body["state"] == "failed")
    assert failed["diagnostic"]["code"] == code
    assert failed["diagnostic"]["method"] == "initialize"
    if failure == "invalid-initialize":
        assert len(failed["diagnostic"]["native_record_ref"]["sha256"]) == 64
    else:
        assert "native_record_ref" not in failed["diagnostic"]
    assert failed["write_status"] == "not_written" and not failed["prompt_terminal"]
    original = details(mcp, task, "diagnostics")
    assert original["diagnostic"] == failed["diagnostic"]
    resource = details(mcp, task, "resource")
    assert not resource["attached"] and resource["native_session_id"] is None
    assert not lab.peers.received("codex", method="turn/start")
