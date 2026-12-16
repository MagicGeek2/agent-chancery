"""Cross-provider admission, original-turn scope and capacity on mode-b/1."""

from dataclasses import replace
from hashlib import sha256
from pathlib import Path
import tomllib

import pytest

from chancery.state.generation import open_state
from chancery.state.modeb_store import AdmissionKey, ModeBError, ReserveRequest, UsageUnit, WriteEvidence
from chancery.state.modeb_projection import ModeBProjection
from tests.fixtures.modeb_tasks import recorded_task


POLICY = (Path(__file__).resolve().parents[1] / "fixtures/state/v026_policy.toml").read_bytes()
REVISION = sha256(POLICY).hexdigest()


@pytest.fixture
def state(tmp_path):
    with open_state(tmp_path / "state") as state:
        yield state


def test_v026_policy_fixture_preserves_distinct_legacy_routes():
    policy = tomllib.loads(POLICY.decode("utf-8"))
    default = policy["permissions"]["codex"]["default"]
    a, b = (policy["routes"][name]["permissions"]["codex"] for name in ("legacy-a", "legacy-b"))
    assert default in a["allowed"]
    assert default not in b["allowed"]
    assert a["default"] == b["default"] == "native/native"
    assert all(route["default"] in route["allowed"] for route in (a, b))


def test_v026_agy_task_inventory_and_prompt_usage_share_the_original_turn(state):
    ref = recorded_task(state, "agy", "agy", terminal="completed", answer="original")
    with state.write() as tx:
        unit = UsageUnit("agy", "prompt", "unit", "acp_prompt_usage", "settled", 1, {"total": 17}, ref=ref)
        assert tx.apply_usage(unit).contribution == {"total": 17}
    with pytest.raises(ModeBError):
        with state.write() as tx:
            tx.apply_usage(replace(unit, ref=replace(ref, provider="dsh")))
    page = ModeBProjection(state).status(ref.task_id)
    assert (page["provider"], page["operation_id"], page["turn_id"]) == ("agy", ref.operation_id, ref.turn_id)


def test_v026_anchors_codex_and_legacy_operations_to_the_right_provider(state):
    kimi = recorded_task(state, "same", "kimi", terminal="completed")
    codex = recorded_task(state, "same", "codex", selection={"policy_revision": REVISION})
    assert kimi.task_id != codex.task_id
    with state.read() as db:
        assert [tuple(row) for row in db.execute(
            "SELECT provider,json_extract(selection,'$.policy_revision') FROM operation ORDER BY provider"
        )] == [("codex", REVISION), ("kimi", None)]
    with pytest.raises(ModeBError):
        with state.write(task=replace(codex, provider="agy")) as tx:
            tx.record_outcome(replace(codex, provider="agy"), "failed", {"reason": "invalid_binding"})


@pytest.mark.parametrize("phase", ["unknown", "not_sent"])
def test_settings_effects_do_not_replace_the_confirmed_baseline_before_prompt_delivery(state, phase):
    baseline = {"settings": {"resolved": {"model": "original"}}}
    first = recorded_task(state, "first", "agy", selection=baseline, terminal="completed")
    key = AdmissionKey("agy", "followup", "second", "a" * 64, 2)
    op = state.admission_store.reserve(ReserveRequest(
        key, "workspace", "project", "next", task_id=first.task_id,
        selection={"settings": {"resolved": {"model": "unconfirmed"}}},
    )).ref
    with state.leases.try_acquire("task", op.task_id, owner_id="new") as lease:
        with state.write(task=op) as tx:
            tx.claim_owner(op.task_id, 1, lease=lease)
            action = tx.begin_action(op, "prompt", "prompt", key.fingerprint, lease=lease, intent={})
            armed = tx.arm(action, lease=lease)
            tx.record_write(armed.action, WriteEvidence(phase, 0 if phase == "not_sent" else None,
                                                       "fixture", zero_effect=phase == "not_sent"), lease=lease)
    with state.read() as db:
        assert db.execute("""SELECT json_extract(selection,'$.settings.resolved.model')
                             FROM operation JOIN turn ON turn.op=operation.id""").fetchall()[0][0] == "original"
        assert db.execute("SELECT count(*) FROM turn").fetchone()[0] == 1


def test_v026_unknown_hold_is_independent_of_business_usage_and_retirement(state):
    op = recorded_task(state, "uncertain", bind=False)
    with state.leases.try_acquire("task", op.task_id, owner_id="owner") as lease:
        with state.write(task=op) as tx:
            tx.claim_owner(op.task_id, 0, lease=lease)
            action = tx.begin_action(op, "prompt", "prompt", "c" * 64, lease=lease, intent={})
            armed = tx.arm(action, lease=lease)
            assert armed.may_send
            tx.record_write(armed.action, WriteEvidence("unknown", None, "fixture"), lease=lease)
            tx.record_outcome(op, "unknown", {"reason": "owner_lost"})
    snapshot = state.admission_store.capacity()
    assert snapshot.active == snapshot.uncertain == 1
    with state.leases.try_acquire("task", op.task_id) as lease:
        lease.verify()
        assert state.admission_store.capacity().uncertain == 1
