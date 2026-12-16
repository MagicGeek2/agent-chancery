"""Mode B storage, projection, and local-only close boundaries."""

from dataclasses import replace

import pytest

from chancery.common import ToolError, fingerprint
from chancery.native.env import DelegationContext
from chancery.state.modeb_projection import select_operation
from chancery.state.modeb_store import AdmissionKey, ModeBState, ReserveRequest
from chancery.tasks import delegation_state as ds
from chancery.tasks.delegation_contract import DelegationGrant
from test_modeb_hosts import _finish
from test_modeb_provider import service, state


def reserve(state, provider, plan):
    key = AdmissionKey(provider, "dispatch", provider, fingerprint(provider), 1)
    return state.admission_store.reserve(ReserveRequest(
        key, "workspace", "project", "prompt", delegation=plan,
        startup={"settings": {"delegation": plan}},
    )).ref


@pytest.mark.parametrize("provider", ["dsh", "kimi", "agy", "codex"])
@pytest.mark.parametrize("origin", ["user_attached", "user_owned"])
def test_external_close_never_starts_or_closes_native_session(state, service, provider, origin, monkeypatch):
    plan = ds.new_delegation(DelegationContext(), False, 2, None, "workspace", {})
    plan["origin"] = origin
    ref = _finish(state, reserve(state, provider, plan), provider, answer=None)
    monkeypatch.setattr(service, "_run_on_owner", lambda *a, **kw: pytest.fail("native control attempted"))
    reply = service.call("close", {"task_id": ref.task_id})
    effect = reply["close_effect"]
    assert effect["origin"] == origin and effect["detach_delegation"] and not effect["archive_native_session"]
    assert reply["task_closed"] and not reply["native_session_closed"]
    assert service.call("close", {"task_id": ref.task_id})["replayed"]
    head = service.call("status", {"task_id": ref.task_id})
    assert head["delegation"]["state"] == "closed" and head["close_effect"] == effect
    with ModeBState.open(state.root) as peer, peer.read() as db:
        projection = ds.project_sessions_and_delegations(db)
        assert db.execute("PRAGMA user_version").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM action WHERE kind='close'").fetchone()[0] == 0
    session, = projection["sessions"]
    node, = projection["delegations"]
    assert session == {"origin": origin, "provider": provider, "session_id": effect["session_id"]}
    assert node["state"] == "closed" and node["grant_summary"] == plan["grant"]


def test_pre_upgrade_records_read_without_rewrite_or_invented_session(state):
    ref = reserve(state, "codex", {})
    with state.read() as db:
        data = ds.project_sessions_and_delegations(db)
        assert data["sessions"] == []
        [row] = data["delegations"]
        assert row["session_id"] is None and row["delegation_id"] == ref.task_id
        assert row["origin"] == "chancery_created" and row["grant_summary"] == {}
        assert not db.total_changes


def test_grant_delta_is_consumed_only_for_the_observed_intervention(state):
    plan = ds.new_delegation(DelegationContext(), True, 2, "allow", "workspace", {})
    ref = _finish(state, reserve(state, "codex", plan), "session", answer=None)
    with state.read() as db:
        thread = ds.session_link(select_operation(db, ref.task_id)).session_id
    with state.write() as tx:
        ds.record_user_interaction(tx, thread, "first")
        sent = ds.saved_plan(select_operation(tx._db, ref.task_id))
        ds.record_user_interaction(tx, thread, "second")
        ds.acknowledge_message(tx, ref, sent)
        current = ds.saved_plan(select_operation(tx._db, ref.task_id))
        assert "event=user_intervened" in ds.render_message("next", current)
        ds.acknowledge_message(tx, ref, current)
    with state.read() as db:
        current = ds.saved_plan(select_operation(db, ref.task_id))
    assert ds.render_message("next", current) == "next"
    assert "event=recovered" in ds.render_message("next", current, recovered=True)
    grant = replace(DelegationGrant.from_dict(current["grant"]), re_delegate="deny")
    changed = ds.render_message("next", current | {"grant": grant.to_dict()})
    assert "re_delegate=deny" in changed and "user_intervened" not in changed


def test_halted_grant_is_not_reactivated_by_supplement(state):
    plan = ds.new_delegation(DelegationContext(), True, 2, "allow", "workspace", {})
    ref = _finish(state, reserve(state, "codex", plan | {"state": "halted"}), "session", answer=None)
    with state.write() as tx:
        row = select_operation(tx._db, ref.task_id)
        ds.record_user_interaction(tx, ds.session_link(row).session_id, "first")
        with pytest.raises(ToolError, match="no longer controls"):
            ds.require_attached(select_operation(tx._db, ref.task_id))


def test_migrated_flat_startup_preserves_user_ownership(state, service):
    from chancery.state.modeb_schema import dump_json

    ref = _finish(state, reserve(state, "dsh", {}), "legacy", answer=None)
    with state.write() as tx:
        tx._db.execute("UPDATE task SET startup=? WHERE task_id=?",
                       (dump_json({"origin": "user_attached"}), ref.task_id))
        tx._db.execute("UPDATE operation SET facts=json_remove(facts,'$.delegation') WHERE operation_id=?",
                       (ref.operation_id,))
    with state.read() as db:
        assert ds.project_sessions_and_delegations(db)["sessions"][0]["origin"] == "user_attached"
    effect = service.call("close", {"task_id": ref.task_id})["close_effect"]
    assert effect["origin"] == "user_attached" and not effect["archive_native_session"]
