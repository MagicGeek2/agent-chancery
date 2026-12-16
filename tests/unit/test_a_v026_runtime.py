"""Exercise shared records and admission through the installed worktree command."""

from contextlib import closing
import json

import pytest

from chancery.state.generation import open_state as State
from chancery.state.policy_file import INITIAL_POLICY
from tests.fixtures.modeb_policy import publish_fixture_policy as write_policy
from uuid import uuid4

from chancery.state.modeb_projection import ModeBProjection, select_operation
from chancery.state.modeb_store import (
    AdmissionKey, AuditCall, RecipientProof, Ref, ReserveRequest, Subscription, UsageUnit, WriteEvidence,
)
from tests.unit.test_modeb_provider import _reserve_and_bind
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
    original_policy = invalid_policy.read_bytes()
    invalid_policy.write_text("schema = [", encoding="utf-8")
    assert loser.call("dispatch", **win)["reason"] == "policy_revision_mismatch"
    assert loser.call("dispatch", **declined)["code"] == "policy_unavailable"
    invalid_policy.write_bytes(original_policy)
    replay = loser.call("dispatch", **win)
    assert replay["replayed"] and replay["operation_id"] == saved["operation_id"]
    assert replay["policy_revision"] == revision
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
    configuration = json.loads(result["text"])
    usage = mcp.call("result", section="usage", **args)
    assert result["turn_id"] == usage["turn_id"] == head["turn_id"]
    assert configuration["effective"]["model"]["native_ref"]["operation_id"] == receipt["operation_id"]
    first = mcp.call("result", section="transcript", limit=15, **args)
    tail = mcp.call("result", section="transcript", offset=first["next_offset"],
                    snapshot_sha256=first["snapshot_sha256"], **args)
    transcript = json.loads(first["text"] + tail["text"])
    assert tail["eof"] and transcript["turn_id"] == head["turn_id"]
    assert transcript["entries"][-1]["answer_ref"] == transcript["answer_ref"]
    assert mcp.call("result", **args)["text"] == "Bound answer"
    wrong = mcp.call("result", section="transcript", offset=first["next_offset"], snapshot_sha256="0" * 64, **args)
    assert wrong["code"] == "snapshot_changed"
    assert mcp.close() == 0


def test_initial_fact_and_delivery_revision_can_be_subscribed_late(lab):
    mcp = connect(lab)
    plan_acp(lab, "kimi", "Synthetic notice")
    receipt = mcp.dispatch("kimi", instruction="Synthetic notice")
    head = settled(mcp, receipt["task_id"])
    assert mcp.close() == 0
    ref = Ref(receipt["task_id"], receipt["operation_id"], head["turn_id"], "kimi")
    session = str(uuid4())
    with State(lab.root) as state:
        notifications = state.notification_store
        with state.write() as tx:
            tx.insert_call_audit(AuditCall("origin", "conn", "dispatch", ref=ref))
            host = Subscription(ref, "origin", "conn", "codex", "recipient", "session", session=session)
            ticket = notifications.subscribe(tx, host)
            assert notifications.subscribe(tx, host) == ticket
        notice, = [item for item in notifications.list_pending(ticket=ticket) if item.event_key == "completed"]
        proof = RecipientProof("codex", "conn", session)
        marker = notice.notification_id
        with state.leases.try_acquire("host", f"delivery:{marker}") as lease, state.write() as tx:
            assert notifications.claim_delivery(tx, marker, proof, lease=lease)
            assert not notifications.claim_delivery(tx, marker, proof, lease=lease)
        with state.leases.try_acquire("host", f"delivery:{marker}") as lease, state.write() as tx:
            assert notifications.recover_delivery(tx, marker, lease=lease)
        assert any(item.notification_id == marker and item.state == "delivery_unknown"
                   for item in notifications.list_pending(ticket=ticket))
        with state.write() as tx:
            tx.insert_call_audit(AuditCall("read", "conn", "result", "host_proof", ref))
            tx.publish_call_audit("read", {
                "client_info": {"name": "codex-mcp-client"}, "client_meta": {"threadId": session},
                "host_observations": [[ticket, "completed", "terminal"]],
                "frame_bytes": 16, "bytes_written": 16, "flushed": True,
            })
            assert notifications.consume(tx, marker, proof, invocation_id="read")
        assert not any(item.notification_id == marker for item in notifications.list_pending(ticket=ticket))


@pytest.mark.parametrize("business,reason", [
    ("succeeded", "bound_answer"), ("failed", "synthetic_endpoint_rejection"), ("unknown", "answer_unconfirmed"),
])
def test_terminal_outcome_and_late_usage_remain_independent(lab, business, reason):
    from chancery.state.modeb_store import TerminalEvidence

    with State(lab.root) as state:
        ref, native, lease, claim = _reserve_and_bind(state)
        with claim, lease, state.write() as tx:
            tx.record_terminal(ref, TerminalEvidence("completed", native, {"reason": reason}), outcome=business)
        assert state.admission_store.capacity().active == 0
        with state.write() as tx:
            late = UsageUnit("usage", "prompt", "unit", "native", "settled", 2, {"total": 42}, ref=ref)
            assert tx.apply_usage(late).contribution == {"total": 42}
        head = ModeBProjection(state).status(ref.task_id)
        assert head["business_outcome"] == business and head["terminal_basis"]["reason"] == reason
        assert state.admission_store.capacity().active == 0
        with state.leases.try_acquire("task", ref.task_id) as guard:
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
            assert state.admission_store.capacity().active == 1
            assert db.execute("SELECT * FROM turn WHERE terminal_kind IS NOT NULL").fetchone() is None
        lab.peers.release("dsh", "cancel-written")
        assert settled(host, task, stop="cancelled")["turn_id"] == original["turn_id"]
        with state.read() as db:
            assert state.admission_store.capacity().active == 0
            terminal = db.execute("SELECT operation_id,turn_id,terminal_kind FROM operation JOIN turn ON turn.op=operation.id").fetchone()
            assert tuple(terminal) == (receipt["operation_id"], original["turn_id"], "cancelled")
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
    with State(lab.root) as state:
        with state.read() as db:
            original = select_operation(db, task_id)
            baseline = original["config"]
        key = AdmissionKey(provider, "followup", "partial", "a" * 64, 2)
        partial = state.admission_store.reserve(ReserveRequest(
            key, original["workspace"], original["project_key"], "partial", task_id=task_id,
            selection={"settings": {"resolved": {"model": "unconfirmed"}}},
            delegation=json.loads(original["facts"]).get("delegation", {}),
        )).ref
        with state.leases.try_acquire("task", task_id, owner_id="probe") as lease:
            with state.write(task=partial) as tx:
                tx.claim_owner(task_id, original["owner_epoch"], lease=lease)
                action = tx.begin_action(partial, "prompt", "prompt", key.fingerprint, lease=lease, intent={})
                armed = tx.arm(action, lease=lease)
                evidence = (WriteEvidence("unknown", None, "transport") if send_unknown else
                            WriteEvidence("not_sent", 0, "transport", zero_effect=True))
                tx.record_write(armed.action, evidence, lease=lease)
                if not send_unknown:
                    tx.release_capacity(partial, basis="not_sent")
        with state.read() as db:
            assert db.execute("SELECT config FROM turn WHERE turn_id=?", (head["turn_id"],)).fetchone()[0] == baseline
            assert db.execute("SELECT count(*) FROM turn").fetchone()[0] == 1
        assert state.admission_store.capacity().uncertain == int(send_unknown)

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
    assert not replay["native_session_closed"] and replay["native_close"] == "pending" and replay["replayed"]
    lab.peers.release("dsh", "native-close-pending", connection=2)
    assert first.receive_call(request)["task_closed"]
    ended = eventually(lambda: second.call("close", task_id=receipt["task_id"]),
                       lambda row: row.get("native_close") == "closed")
    assert ended["replayed"]
    assert len(lab.peers.received("dsh", connection=2, method="session/close")) == 1
    assert not lab.peers.received("dsh", connection=2, method="session/prompt")
    assert first.close() == second.close() == 0
