"""Exercise shared records and admission through the installed worktree command."""

from contextlib import closing
from datetime import datetime, timedelta
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from chancery.common import ToolError, utc_now
from chancery.state import State
from chancery.state.policy_file import INITIAL_POLICY, write_policy
from chancery.state.v026 import AdmissionKey, AdmissionRecord, OperationRef
from chancery.state.v026_store import admissions, notifications, observations
from chancery.tasks import TaskService
from chancery.tasks.records import finish_observation, new_operation, prompt_action, task_row, transition_action, turn_row
from tests.contract.mcp_cases import chunk, eventually, native_recv, native_result, native_session, prompt, settled
from tests.contract.v024_cases import connect, plan_acp
from tests.contract.v024_codex_cases import begin_codex, codex_answer, final_turn, opening
from tests.peers.codex_frames import history_steps, turn_steps
from tests.peers.control import startup_steps


def _policy(root, maximum):
    return write_policy(root, INITIAL_POLICY + f"\n[delegation]\nmax_active = {maximum}\n".encode())


def test_shared_capacity_is_atomic_across_two_services_and_replay_precedes_policy(lab):
    with closing(State(lab.root)):
        revision = _policy(lab.root, 1)
    first, second = connect(lab), connect(lab)
    for provider in ("kimi", "dsh"):
        plan_acp(lab, provider, "Synthetic capacity probe", gates=("hold",))
    refs = []
    for host, provider in ((first, "kimi"), (second, "dsh")):
        args = {"provider": provider, "workspace": str(lab.workspace), "instruction": "Synthetic capacity probe",
                "request_key": provider}
        refs.append((host, args, host.begin_call("dispatch", **args)))
    replies = [(host, args, host.receive_call(rpc)) for host, args, rpc in refs]
    successful = [(host, args, result) for host, args, result in replies if result.get("operation_id")]
    blocked = [(host, args, result) for host, args, result in replies if not result.get("operation_id")]
    [(winner, win, saved)] = successful
    [(loser, declined, denial)] = blocked
    assert denial["code"] == "capacity_reached"
    assert denial["accepted"] is False and denial["active"] == 1 and denial["available"] == 0
    assert saved["policy_revision"] == revision
    lab.peers.wait_gate(win["provider"], "hold")
    invalid_policy = lab.root / "policy.toml"
    invalid_policy.write_text("schema = [", encoding="utf-8")
    replay = loser.call("dispatch", **win)
    assert replay["replayed"] and replay["operation_id"] == saved["operation_id"]
    assert replay["policy_revision"] == revision
    assert loser.call("dispatch", **declined)["code"] == "policy_unavailable"
    _policy(lab.root, 1)
    lab.peers.release(win["provider"], "hold")
    assert settled(winner, saved["task_id"])["prompt_terminal"]
    accepted = loser.call("dispatch", **declined)
    assert accepted["operation_id"] and accepted["operation_id"] != saved["operation_id"]
    lab.peers.release(declined["provider"], "hold")
    assert settled(loser, accepted["task_id"])["prompt_terminal"]
    assert first.close() == second.close() == 0


def test_original_configuration_and_transcript_share_turn_scope(lab):
    mcp = connect(lab)
    plan_acp(lab, "kimi", "Synthetic configuration read", answer="Bound answer")
    receipt = mcp.dispatch("kimi", instruction="Synthetic configuration read")
    head = settled(mcp, receipt["task_id"])
    assert head["turn_id"]
    args = {"task_id": receipt["task_id"], "turn_id": head["turn_id"]}
    result = mcp.call("result", section="configuration", **args)
    configuration = json.loads(result["text"])["turn_configuration"]
    usage = json.loads(mcp.call("result", section="usage", **args)["text"])
    assert configuration == usage["turns"][0]["turn_configuration"]
    assert configuration["effective"]["fields"]["model"]["level"] == "unknown"
    first = mcp.call("result", section="transcript", limit=15, **args)
    tail = mcp.call("result", section="transcript", offset=first["next_offset"],
                    snapshot_sha256=first["snapshot_sha256"], **args)
    assert tail["eof"] and json.loads(first["text"] + tail["text"])["entries"][-1]["text"] == "Bound answer"
    wrong = mcp.call("result", section="transcript", offset=first["next_offset"], snapshot_sha256="0" * 64, **args)
    assert wrong["code"] == "snapshot_changed"
    assert mcp.close() == 0


def test_initial_fact_and_delivery_revision_can_be_subscribed_late(lab):
    mcp = connect(lab)
    plan_acp(lab, "kimi", "Synthetic notice")
    receipt = mcp.dispatch("kimi", instruction="Synthetic notice")
    head = settled(mcp, receipt["task_id"])
    assert mcp.close() == 0
    ref = OperationRef("kimi", receipt["task_id"], receipt["operation_id"])
    with closing(State(lab.root)) as state, state.write() as db:
        call = db.execute("SELECT invocation_id,connection_id FROM call_audit WHERE operation_id=? AND tool='dispatch'",
                          (ref.operation_id,)).fetchone()
        binding = {"state_root_id": state.state_root_id, "provider": ref.provider, "task_id": ref.task_id,
                   "operation_id": ref.operation_id, "turn_id": head["turn_id"]}
        event = {"binding": binding, "kind": "completed", "revision": "terminal-probe", "facts": {},
                 "recorded_at": "2026-11-28T00:00:00Z"}
        event_id = notifications.publish(db, event)
        assert event_id == notifications.publish(db, event)
        host = {"host": "codex", "recipient_key": "synthetic", "host_session": "caller", "host_context": "scope",
                "channel": "event_wake", "progress_interval_seconds": None,
                "origin_invocation_id": call[0], "connection_id": call[1]}
        ticket = notifications.subscribe(db, ref, host)
        assert ticket == notifications.subscribe(db, ref, host)
        [pending] = notifications.pending_deliveries(db, ticket, limit=10)
        marker = pending["notification_id"]
        proof = {"event_id": event_id, "revision": event["revision"], "operation_id": ref.operation_id,
                 "ticket": ticket, "via": "host_session",
                 **{k: host[k] for k in ("host", "host_session", "host_context")}}
        assert notifications.claim_delivery(db, marker, proof | {"token": "unique"})
        assert not notifications.claim_delivery(db, marker, proof | {"token": "wrong"})
        assert notifications.record_delivery(db, marker, "delivery_unknown", claim_token="unique", facts={})
        assert not notifications.consume(db, marker, proof | {"host_context": "other"})
        assert notifications.consume(db, marker, proof)
        assert not notifications.consume(db, marker, proof)


@pytest.mark.parametrize("business,reason", [
    ("succeeded", "bound_answer"), ("failed", "synthetic_endpoint_rejection"), ("unknown", "answer_unconfirmed"),
])
def test_terminal_outcome_and_late_usage_remain_independent(lab, business, reason):
    host = connect(lab)
    plan_acp(lab, "kimi", "Synthetic stop evidence")
    receipt = host.dispatch("kimi", instruction="Synthetic stop evidence")
    head = settled(host, receipt["task_id"])
    assert host.close() == 0
    reference = OperationRef("kimi", receipt["task_id"], receipt["operation_id"])
    with closing(State(lab.root)) as state, state.write() as db:
        binding = {"state_root_id": state.state_root_id, "provider": "kimi", "task_id": reference.task_id,
                   "operation_id": reference.operation_id, "turn_id": head["turn_id"]}
        # Native projections may already have saved evidence during the round.
        latest = max(datetime.fromisoformat(row[0]) for row in db.execute("""
            SELECT observed_at FROM v026_native_terminal
            UNION ALL SELECT observed_at FROM v026_business_outcome
            UNION ALL SELECT observed_at FROM v026_settlement
        """))
        evidence = {"binding": binding, "source_ref": "fixture"}
        retirement = db.execute("SELECT state,write_released_at FROM v026_retirement WHERE task_id=?",
                                (reference.task_id,)).fetchone()
        assert retirement is not None
        stale = evidence | {"observed_at": latest.isoformat(timespec="microseconds").replace("+00:00", "Z")}
        evidence["observed_at"] = (latest + timedelta(seconds=1)).isoformat(timespec="microseconds").replace("+00:00", "Z")
        observations.record_outcome(db, reference, business, evidence | {"reason": reason})
        observations.record_settlement(db, reference, "pending", evidence)
        assert admissions.capacity(db, limit=1).active == 0
        assert db.execute("SELECT kind FROM v026_native_terminal").fetchone()[0] == "native_stop"
        assert db.execute("SELECT state FROM v026_settlement").fetchone()[0] == "pending"
        older_business = "failed" if business == "succeeded" else "succeeded"
        observations.record_outcome(db, reference, older_business, stale)
        settled_at = (latest + timedelta(seconds=2)).isoformat(timespec="microseconds").replace("+00:00", "Z")
        observations.record_settlement(db, reference, "settled", evidence | {"observed_at": settled_at})
        assert tuple(db.execute("SELECT state,reason FROM v026_business_outcome").fetchone()) == (business, reason)
        assert db.execute("SELECT state FROM v026_settlement").fetchone()[0] == "settled"
        assert db.execute("SELECT released_at,release_basis FROM v026_capacity").fetchone()[1] == "native_terminal"
        assert db.execute("SELECT state,write_released_at FROM v026_retirement WHERE task_id=?",
                          (reference.task_id,)).fetchone() == retirement
        identity = json.loads(task_row(db, reference.task_id)["head_json"])["lock_identity"]
        guard = state.try_task_lock(reference.task_id, identity)
        assert guard is not None
        with closing(guard):
            guard.verify()


def test_cancel_releases_capacity_only_after_the_original_prompt_ends(lab):
    host = connect(lab)
    session = native_session("dsh")
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session),
        prompt(session, "original"),
        native_recv("session/cancel", {"sessionId": session}),
        {"gate": "cancel-written"},
        native_result("original", stopReason="cancelled"),
    ])
    receipt = host.dispatch("dsh")
    task = receipt["task_id"]
    original = eventually(lambda: host.call("status", task_id=task),
                          lambda row: row.get("turn_id") and row.get("write_status") == "written")

    with closing(State(lab.root)) as state:
        cancellation = host.call("cancel", task_id=task)
        assert cancellation["operation_id"] == receipt["operation_id"]
        lab.peers.wait_gate("dsh", "cancel-written")
        with state.read() as db:
            assert admissions.capacity(db, limit=1).active == 1
            assert db.execute("SELECT * FROM v026_native_terminal").fetchone() is None
        lab.peers.release("dsh", "cancel-written")
        assert settled(host, task, stop="cancelled")["turn_id"] == original["turn_id"]
        with state.read() as db:
            assert admissions.capacity(db, limit=1).active == 0
            terminal = db.execute("SELECT operation_id,turn_id,kind FROM v026_native_terminal").fetchone()
            assert tuple(terminal) == (receipt["operation_id"], original["turn_id"], "native_stop")
    assert host.close() == 0


@pytest.mark.parametrize("provider", ("codex", "dsh"))
@pytest.mark.parametrize("send_unknown", (False, True), ids=("not-sent", "send-unknown"))
def test_followup_gate_after_partial_settings_uses_the_original_session(lab, provider, send_unknown):
    codex = provider == "codex"
    host = connect(lab, codex=codex)
    if codex:
        lab.peers.plan(provider, [*opening(lab), *history_steps(lab.workspace), *turn_steps(), *final_turn(lab)])
        receipt, _ = begin_codex(host, lab)
        head = codex_answer(host, receipt)
    else:
        session = plan_acp(lab, provider, "first turn")
        receipt = host.dispatch(provider, instruction="first turn")
        head = settled(host, receipt["task_id"])
    assert host.close() == 0
    task_id = receipt["task_id"]
    first_ref = OperationRef(provider, task_id, receipt["operation_id"])

    with closing(State(lab.root)) as state, state.write() as db:
        task = task_row(db, task_id)
        binding = {"state_root_id": state.state_root_id, "provider": provider, "task_id": task_id,
                   "operation_id": first_ref.operation_id, "turn_id": head["turn_id"]}
        fields = observations.confirmed_settings(db, first_ref)
        if fields is None:
            saved = db.execute("SELECT selection_json FROM v026_operation WHERE operation_id=?",
                               (first_ref.operation_id,)).fetchone()[0]
            baseline = {"model": "confirmed-model", "reasoning_effort": "high"} | json.loads(saved)["settings"]["resolved"]
            fields = {key: {"value": value, "level": "native_session_setting", "source": "fixture",
                            "binding": binding, "observed_at": utc_now()} for key, value in baseline.items()}
            observations.confirm_settings(db, first_ref, fields)

        key = AdmissionKey(provider, "followup", "partial-settings", "fixture-fingerprint", 2)
        operation = new_operation(db, task, (provider, key.kind, key.request_key, key.fingerprint),
                                  "must not be replayed", Mock(invocation_id="fixture-admission"))
        partial = OperationRef(provider, task_id, operation["operation_id"])
        action = prompt_action(db, partial.operation_id, provider)
        resolved = {"model": "partially-applied-model", "reasoning_effort": "low"}
        selection = {"settings": {"explicit": resolved, "inherited": {}, "resolved": resolved,
                                  "sources": dict.fromkeys(resolved, "explicit")}, "progress_interval_seconds": None}
        admissions.reserve(db, key, AdmissionRecord(partial, action["action_id"], receipt["policy_revision"], "default",
                                                    "claude", operation["accepted_at"], None, selection), limit=None)
        binding = {key: value for key, value in binding.items() if key != "turn_id"} | {"operation_id": partial.operation_id}
        for effect in ("attempting", "applied"):
            observations.record_setting_effect(db, partial, {
                "action_id": "partial-model", "field": "model", "value": resolved["model"], "state": effect,
                "evidence": {"binding": binding, "source_ref": "fixture", "observed_at": utc_now()},
            })
        if send_unknown:
            transition_action(db, action, "attempting", provider=provider)
        finish_observation(db, partial.operation_id, "failed", "native_settings_mismatch", provider=provider)
        assert turn_row(db, partial.operation_id, provider) is None
        action = prompt_action(db, partial.operation_id, provider)
        assert action["phase"] == ("unknown" if send_unknown else "not_sent")
        assert observations.confirmed_settings(db, partial) == fields

        cold = SimpleNamespace(session=None, eof=False, unusable=False, integrity_error=None)
        task = task_row(db, task_id)
        if send_unknown:
            with pytest.raises(ToolError) as denied:
                TaskService._followup_ready(db, task, cold)
            assert denied.value.code == "recovery_unavailable"
        else:
            TaskService._followup_ready(db, task, cold)

    # The ACP program exercises regular MCP admission and the saved native ID.
    # Codex's public cold path also depends on B's pending package import fix.
    if not codex and not send_unknown:
        lab.peers.plan(provider, [
            *startup_steps(provider, lab.workspace, session_id=session, resume=True),
            prompt(session, "resume", "continue with the original settings"),
            chunk(provider, session, "resumed", message="message-2"),
            native_result("resume", stopReason="end_turn"),
        ], connection=2)
        reader = connect(lab)
        saved = reader.call("followup", task_id=task_id, instruction="continue with the original settings",
                            request_key="recover")
        assert saved.get("operation_id") and "code" not in saved, saved
        assert settled(reader, task_id)["operation_id"] == saved["operation_id"]
        resumes = lab.peers.received(provider, connection=2, method="session/resume")
        assert [call["params"]["sessionId"] for call in resumes] == [session]
        assert len(lab.peers.received(provider, connection=2, method="session/prompt")) == 1
        assert not lab.peers.received(provider, connection=2, method="session/new")
        assert reader.close() == 0


def test_cold_close_fences_followup_before_a_second_service_can_write(lab):
    initial = connect(lab)
    session = plan_acp(lab, "dsh", "Synthetic original before close")
    receipt = initial.dispatch("dsh", instruction="Synthetic original before close")
    assert settled(initial, receipt["task_id"])["prompt_terminal"]
    assert initial.close() == 0
    lab.peers.plan("dsh", [
        *startup_steps("dsh", lab.workspace, session_id=session, resume=True),
        native_recv("session/close", {"sessionId": session}, capture_id="close"),
        {"gate": "native-close-pending"},
        native_result("close"),
    ], connection=2)
    first, second = connect(lab), connect(lab)
    request = first.begin_call("close", task_id=receipt["task_id"])
    lab.peers.wait_gate("dsh", "native-close-pending", connection=2)
    refused = second.call("followup", task_id=receipt["task_id"], request_key="no-new-prompt", instruction="Synthetic")
    assert refused["reason"] == "task_closed" and refused["accepted"] is False
    replay = second.call("close", task_id=receipt["task_id"])
    assert replay["task_closed"] and replay["native_close"] == "pending" and replay["replayed"]
    lab.peers.release("dsh", "native-close-pending", connection=2)
    assert first.receive_call(request)["task_closed"]
    ended = eventually(lambda: second.call("close", task_id=receipt["task_id"]),
                       lambda row: row.get("native_close") == "closed")
    assert ended["replayed"]
    assert len(lab.peers.received("dsh", connection=2, method="session/close")) == 1
    assert not lab.peers.received("dsh", connection=2, method="session/prompt")
    assert first.close() == second.close() == 0
