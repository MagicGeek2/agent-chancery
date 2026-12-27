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


def reserve(state, provider, plan, *, request_key=None):
    token = request_key or provider
    key = AdmissionKey(provider, "dispatch", token, fingerprint(token), 1)
    return state.admission_store.reserve(ReserveRequest(
        key, "workspace", "project", "prompt", delegation=plan,
        startup={"settings": {"delegation": plan}},
    )).ref


@pytest.mark.parametrize("provider", ["dsh", "kimi", "agy", "codex", "grok"])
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
        assert db.execute("PRAGMA user_version").fetchone()[0] == 2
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


@pytest.mark.parametrize("provider", ["grok", "dsh"])
@pytest.mark.parametrize("mode", [
    "unbound", "unbound_attach_not_sent", "bound", "half_created_unconfirmed",
    "half_created_confirmed", "attach_sent_without_facts", "attach_crashed_unknown",
])
def test_grok_and_dsh_local_close_requires_native_cleanup_only_for_bound_session(state, service, monkeypatch, provider, mode):
    from chancery import control
    from chancery.state.modeb_schema import dump_json, load_json
    from chancery.state.modeb_store import ModeBError, WriteEvidence

    plan = ds.new_delegation(DelegationContext(), False, 2, None, "workspace", {})
    ref = reserve(state, provider, plan, request_key=f"{provider}-{mode}")
    if mode == "bound":
        ref = _finish(state, ref, provider, answer=None)
        with pytest.raises(ModeBError, match="require a confirmed close"), state.write() as tx:
            tx.close_local(ref)
        with pytest.raises(ToolError) as exc:
            control.close_task(state.root, ref.task_id, local_only=False)
        assert exc.value.code == "native_close_required"
        return

    conn = f"conn-{provider}-{mode}"
    with state.leases.try_acquire("task", ref.task_id, owner_id="writer") as lease:
        with state.write() as tx:
            owner = tx.claim_owner(ref.task_id, 0, lease=lease)
            if mode in ("unbound_attach_not_sent", "half_created_unconfirmed", "half_created_confirmed",
                        "attach_sent_without_facts", "attach_crashed_unknown"):
                attach = tx.begin_action(
                    ref, "attach", f"{conn}:session/new:2", "a" * 64, lease=lease,
                    intent={"command": "session/new", "native_rpc_id": 2},
                )
                armed = tx.arm(attach, lease=lease).action
                if mode == "unbound_attach_not_sent":
                    tx.record_write(armed, WriteEvidence("not_sent", 0, "busy", zero_effect=True), lease=lease)
                elif mode != "attach_crashed_unknown":
                    tx.record_write(armed, WriteEvidence("sent", 42, "written", native_id=2), lease=lease)
            if mode == "attach_crashed_unknown":
                # Simulate crash after arming session/new: a subsequent owner claim fences attempting -> unknown.
                tx.claim_owner(ref.task_id, owner.epoch, lease=lease)
            assert tx.fail_unarmed_prompt(ref, "native_start_failed", lease=lease)
            if mode in ("half_created_unconfirmed", "half_created_confirmed"):
                row = select_operation(tx._db, ref.task_id)
                facts = load_json(row["facts"])
                facts["startup_native_session"] = {
                    "session_id": f"native-{provider}-1",
                    "connection_id": conn,
                    "cleanup": "confirmed" if mode == "half_created_confirmed" else "unconfirmed",
                }
                tx._db.execute("UPDATE operation SET facts=? WHERE operation_id=?",
                               (dump_json(facts), ref.operation_id))

    if mode in ("half_created_unconfirmed", "attach_sent_without_facts", "attach_crashed_unknown"):
        with pytest.raises(ModeBError, match="require a confirmed close"), state.write() as tx:
            tx.close_local(ref)
        with pytest.raises(ToolError) as exc:
            control.close_task(state.root, ref.task_id, local_only=False)
        assert exc.value.code == "native_close_required"
        # Explicit --local-only detach remains available for operator recovery.
        detached = control.close_task(state.root, ref.task_id, local_only=True)
        assert detached["task_closed"] and not detached["native_session_closed"] and not detached["replayed"]
        return

    monkeypatch.setattr(service, "_run_on_owner", lambda *a, **kw: pytest.fail("native control attempted"))
    reply = service.call("close", {"task_id": ref.task_id})
    assert reply["task_closed"] and not reply["native_session_closed"] and not reply["replayed"]
    assert service.call("close", {"task_id": ref.task_id})["replayed"]

    ref2 = reserve(state, provider, plan, request_key=f"{provider}-{mode}-cli")
    conn2 = f"conn2-{provider}-{mode}"
    with state.leases.try_acquire("task", ref2.task_id, owner_id="writer") as lease:
        with state.write() as tx:
            tx.claim_owner(ref2.task_id, 0, lease=lease)
            if mode in ("unbound_attach_not_sent", "half_created_confirmed"):
                attach = tx.begin_action(
                    ref2, "attach", f"{conn2}:session/new:2", "a" * 64, lease=lease,
                    intent={"command": "session/new", "native_rpc_id": 2},
                )
                armed = tx.arm(attach, lease=lease).action
                if mode == "unbound_attach_not_sent":
                    tx.record_write(armed, WriteEvidence("not_sent", 0, "busy", zero_effect=True), lease=lease)
                else:
                    tx.record_write(armed, WriteEvidence("sent", 42, "written", native_id=2), lease=lease)
            assert tx.fail_unarmed_prompt(ref2, "native_start_failed", lease=lease)
            if mode == "half_created_confirmed":
                row = select_operation(tx._db, ref2.task_id)
                facts = load_json(row["facts"])
                facts["startup_native_session"] = {
                    "session_id": f"native-{provider}-2",
                    "connection_id": conn2,
                    "cleanup": "confirmed",
                }
                tx._db.execute("UPDATE operation SET facts=? WHERE operation_id=?",
                               (dump_json(facts), ref2.operation_id))
    cli_reply = control.close_task(state.root, ref2.task_id, local_only=False)
    assert cli_reply["task_closed"] and not cli_reply["native_session_closed"] and not cli_reply["replayed"]
    assert control.close_task(state.root, ref2.task_id, local_only=False)["replayed"]


@pytest.mark.parametrize(("provider", "delete_outcome", "expect_local_close"), [
    ("dsh", "unused", False),
    ("grok", "true", True),
    ("grok", "false", False),
    ("grok", "raise", False),
])
def test_controller_startup_failure_and_grok_cleanup_control_local_close(
    state, service, monkeypatch, provider, delete_outcome, expect_local_close,
):
    from contextlib import nullcontext
    from types import SimpleNamespace

    from chancery import control
    from chancery.native import NativeError, grok
    from chancery.native.modeb import ACPConnection
    from chancery.state.modeb_schema import load_json
    from chancery.state.modeb_store import ModeBError
    from chancery.tasks import modeb_controller as mc

    class FakeACPConnection(ACPConnection):
        def __init__(self, provider_name, workspace, settings, receive, verify_owner, *,
                     original=None, send_rpc=None, observe_stage=None):
            self.provider = provider_name
            self.closed = False
            self.send_rpc = send_rpc
            self.transport = SimpleNamespace(launch_guard=None)
            self.write_guard = None
            self.adapter = SimpleNamespace(
                session_id=None, session_start_method="session/new", argv=[provider_name], env={},
            )

        def send(self, raw, *, authorize=None):
            if authorize is not None:
                authorize()

        def open(self, *, configure=True, on_session=None):
            self.send_rpc("session/new", 2, b'{"jsonrpc":"2.0","id":2,"method":"session/new"}')
            self.adapter.session_id = f"{self.provider}-half-session"
            if on_session is not None:
                on_session(self.adapter.session_id, "", {"session_start_method": "session/new"})
            raise NativeError("configure failed after session/new", origin="native_rpc_error", write_status="not_written")

        def drain(self):
            return None

        def stop(self):
            self.closed = True

        def shutdown(self):
            self.closed = True
            return {"resources_released": True, "controller_terminated": False}

    monkeypatch.setattr(mc, "ACPConnection", FakeACPConnection)
    monkeypatch.setattr(mc, "observe_transport_start", lambda *_a, **_kw: nullcontext())
    if delete_outcome == "true":
        monkeypatch.setattr(grok, "delete_session", lambda *a, **kw: True)
    elif delete_outcome == "false":
        monkeypatch.setattr(grok, "delete_session", lambda *a, **kw: False)
    elif delete_outcome == "raise":
        monkeypatch.setattr(grok, "delete_session", lambda *a, **kw: (_ for _ in ()).throw(ToolError("failed", "boom")))

    plan = ds.new_delegation(DelegationContext(), False, 2, None, "workspace", {})
    ref = reserve(state, provider, plan, request_key=f"real-start-{provider}-{delete_outcome}")
    lease = state.leases.try_acquire("task", ref.task_id, owner_id="writer")
    assert lease is not None
    with state.write() as tx:
        owner = tx.claim_owner(ref.task_id, 0, lease=lease)
    claim = SimpleNamespace(close=lambda: None)
    controller = mc.ModeBController(service, ref, "workspace", lease, claim, owner)
    controller.delegation = plan
    selection = {"settings": {"resolved": {"permissions.mode": "default"}}}
    monkeypatch.setattr(service, "native_settings", lambda *_a, **_kw: {})
    monkeypatch.setattr(service, "action_audit", lambda *_a, **_kw: None)
    monkeypatch.setattr(service, "released", lambda *_a, **_kw: None)

    controller.post(lambda: controller.begin(ref, "hello", None, selection, None))
    controller._run()

    with state.read() as db:
        row = select_operation(db, ref.task_id)
        startup = load_json(row["facts"]).get("startup_native_session")
        assert startup is not None and startup["session_id"] == f"{provider}-half-session"
        assert startup["connection_id"] == controller.connection
        assert startup["cleanup"] == ("confirmed" if expect_local_close else "unconfirmed")

    if expect_local_close:
        with state.write() as tx:
            assert tx.close_local(ref)
    else:
        with pytest.raises(ModeBError, match="require a confirmed close"), state.write() as tx:
            tx.close_local(ref)
        with pytest.raises(ToolError) as exc:
            control.close_task(state.root, ref.task_id, local_only=False)
        assert exc.value.code == "native_close_required"
        detached = control.close_task(state.root, ref.task_id, local_only=True)
        assert detached["task_closed"] and not detached["native_session_closed"]


@pytest.mark.parametrize("window", ["before_session_callback", "during_configure_ok", "during_configure_error"])
def test_dsh_startup_close_after_session_new_closes_native_session_once(state, service, monkeypatch, window):
    from contextlib import nullcontext
    from threading import Event, Thread
    from types import SimpleNamespace

    from chancery.native import NativeError
    from chancery.native.modeb import ACPConnection
    from chancery.state.modeb_schema import load_json
    from chancery.state.modeb_store import has_unconfirmed_native_session
    from chancery.tasks import modeb_controller as mc

    sent_methods = []
    rpc_seq = [2]
    in_window = Event()
    release_window = Event()

    class FakeACPConnection(ACPConnection):
        def __init__(self, provider_name, workspace, settings, receive, verify_owner, *,
                     original=None, send_rpc=None, observe_stage=None):
            self.provider = provider_name
            self.closed = False
            self.send_rpc = send_rpc
            self.transport = SimpleNamespace(launch_guard=None)
            self.write_guard = None
            self.adapter = SimpleNamespace(
                session_id=None, session_start_method="session/new", argv=[provider_name], env={},
            )

        def next_rpc(self):
            rpc_seq[0] += 1
            return rpc_seq[0]

        def send(self, raw, *, authorize=None):
            if authorize is not None:
                authorize()

        def rpc(self, method, params, *, ident=None, expected_session=None, send=None):
            sent_methods.append((method, params))
            if send is not None:
                send(b'{"jsonrpc":"2.0","id":3,"method":"session/close"}')
            return {"closed": True}, {"sha256": "b" * 64}

        def open(self, *, configure=True, on_session=None):
            sent_methods.append(("session/new", {}))
            self.send_rpc("session/new", 2, b'{"jsonrpc":"2.0","id":2,"method":"session/new"}')
            self.adapter.session_id = "dsh-race-session"
            if window == "before_session_callback":
                in_window.set()
                assert release_window.wait(5)
            if on_session is not None:
                on_session(self.adapter.session_id, "", {"session_start_method": "session/new"})
            if window != "before_session_callback":
                in_window.set()
                assert release_window.wait(5)
            if window == "during_configure_error":
                raise NativeError("configure failed", origin="native_rpc_error", write_status="not_written")
            return {"effective_model": "deepseek-chat"}

        def drain(self):
            return None

        def stop(self):
            self.closed = True

        def shutdown(self):
            self.closed = True
            return {"resources_released": True, "controller_terminated": False}

    monkeypatch.setattr(mc, "ACPConnection", FakeACPConnection)
    monkeypatch.setattr(mc, "observe_transport_start", lambda *_a, **_kw: nullcontext())
    monkeypatch.setattr(service, "native_settings", lambda *_a, **_kw: {})
    monkeypatch.setattr(service, "action_audit", lambda *_a, **_kw: None)
    monkeypatch.setattr(service, "released", lambda *_a, **_kw: None)

    plan = ds.new_delegation(DelegationContext(), False, 2, None, "workspace", {})
    ref = reserve(state, "dsh", plan, request_key=f"dsh-startup-close-{window}")
    lease = state.leases.try_acquire("task", ref.task_id, owner_id="writer")
    assert lease is not None
    with state.write() as tx:
        owner = tx.claim_owner(ref.task_id, 0, lease=lease)
    claim = SimpleNamespace(close=lambda: None)
    controller = mc.ModeBController(service, ref, "workspace", lease, claim, owner)
    controller.delegation = plan
    selection = {"settings": {"resolved": {"permissions.mode": "default"}}}

    controller.post(lambda: controller.begin(ref, "hello", None, selection, None))
    worker = Thread(target=controller._run, daemon=True)
    worker.start()
    assert in_window.wait(5)
    reply = controller.stop_startup(ref, "close", None)
    assert reply is not None and reply["session_close_requested"] and reply["acceptance"] == "prompt_not_sent"
    release_window.set()
    worker.join(timeout=5)
    assert not worker.is_alive()

    close_calls = [params for method, params in sent_methods if method == "session/close"]
    assert close_calls == [{"sessionId": "dsh-race-session"}]
    assert all(method != "session/prompt" for method, _ in sent_methods)
    with state.read() as db:
        row = select_operation(db, ref.task_id)
        assert load_json(row["head"]).get("closed") is True
        assert row["turn_id"] is None and row["prompt_phase"] == "not_sent"
        assert row["close_phase"] == "confirmed"
        startup = load_json(row["facts"]).get("startup_native_session")
        assert startup == {"session_id": "dsh-race-session", "connection_id": controller.connection, "cleanup": "confirmed"}
        assert not has_unconfirmed_native_session(row)


@pytest.mark.parametrize("guard", [
    "eligible_closed",
    "eligible_closed_no_history",
    "eligible_closed_rpc_timeout",
    "eligible_open_current_epoch",
    "eligible_explicit_json_null_active_history",
    "normal_exit_history_active_with_cancel",
    "stale_open_epoch",
    "missing_unconfirmed_code",
    "retirement_unconfirmed",
    "group_not_exited",
    "resources_not_released",
    "history_active",
    "history_active_with_cancel",
    "normal_exit_history_active",
    "prompt_phase_unknown",
    "non_codex",
    "writer_unknown",
])
def test_codex_controller_terminated_unconfirmed_history_slot_recovery(state, service, monkeypatch, guard):
    from uuid import uuid4

    from chancery.native import process as native_process
    from chancery.state.modeb_schema import dump_json, load_json
    from chancery.state.modeb_store import NativeBinding, TerminalEvidence, WriteEvidence

    provider = "kimi" if guard == "non_codex" else "codex"
    plan = ds.new_delegation(DelegationContext(), False, 2, None, "workspace", {})
    ref = reserve(state, provider, plan, request_key=f"recover-{guard}")
    writer_id = {"pid": 999999, "pgid": 999999, "birth": "1:1", "scope": "darwin:old-boot", "host": "same-host"}
    normal_exit = guard in ("normal_exit_history_active", "normal_exit_history_active_with_cancel")
    with state.leases.try_acquire("task", ref.task_id, owner_id="writer") as lease:
        with state.write() as tx:
            owner = tx.claim_owner(ref.task_id, 0, lease=lease)
            if guard in ("eligible_closed", "stale_open_epoch"):
                owner = tx.claim_owner(ref.task_id, owner.epoch, lease=lease)
            binding = NativeBinding(
                home="/tmp/codex-home",
                session_id=str(uuid4()) if provider == "codex" else "session-1",
                connection_id="conn-1",
                owner_epoch=owner.epoch, prompt_seq=1, native_turn_id="native-turn-1",
                client_user_message_id="msg-1", writer_process_identity=writer_id,
            )
            ref = tx.bind_turn(ref, binding, {}, lease=lease)
            resolved = tx._resolve(ref, turn=True)
            row = select_operation(tx._db, ref.task_id)
            prompt = tx.begin_action(ref, "prompt", f"prompt:{resolved['op_pk']}", "a" * 64, lease=lease, intent={})
            armed = tx.arm(prompt, lease=lease).action
            prompt_phase = "unknown" if guard == "prompt_phase_unknown" else "sent"
            tx.record_write(armed, WriteEvidence(prompt_phase, None if prompt_phase == "unknown" else 2, "written"), lease=lease)
            if guard in ("history_active_with_cancel", "normal_exit_history_active_with_cancel"):
                cancel = tx.begin_action(ref, "cancel", "cancel", "b" * 64, lease=lease, intent={})
                armed_cancel = tx.arm(cancel, lease=lease).action
                tx.record_write(armed_cancel, WriteEvidence("sent", 2, "written"), lease=lease)
            facts = load_json(row["facts"])
            facts["retirement"] = {
                "state": "unconfirmed" if guard == "retirement_unconfirmed" else "closed",
                "cleanup": {
                    "controller_terminated": not normal_exit,
                    "process_exited": True,
                    "process_group_exited": guard != "group_not_exited",
                    "resources_released": guard != "resources_not_released",
                },
            }
            tx._db.execute("UPDATE operation SET facts=? WHERE id=?", (dump_json(facts), resolved["op_pk"]))
            progress = load_json(row["progress"] or "{}")
            stage = progress.setdefault("stage", {})
            history_epoch = 1 if guard in ("eligible_closed", "stale_open_epoch") else owner.epoch
            if guard in ("missing_unconfirmed_code", "eligible_closed_rpc_timeout"):
                stage["native_history"] = {
                    "code": "native_rpc_timeout",
                    "method": "thread/turns/list",
                    "owner_epoch": owner.epoch,
                }
            elif guard != "eligible_closed_no_history":
                stage["native_history"] = {
                    "code": "native_history_terminal_unconfirmed",
                    "method": "thread/turns/list",
                    "owner_epoch": history_epoch,
                }
            if guard in ("history_active", "history_active_with_cancel",
                         "normal_exit_history_active", "normal_exit_history_active_with_cancel"):
                stage["recovered_active_history"] = {"seq": 1, "sha256": "a" * 64}
            elif guard == "eligible_explicit_json_null_active_history":
                stage["recovered_active_history"] = None
            tx._db.execute("UPDATE turn SET progress=? WHERE op=?", (dump_json(progress), resolved["op_pk"]))
            head = load_json(row["head"])
            head["closed"] = guard not in (
                "eligible_open_current_epoch", "stale_open_epoch", "missing_unconfirmed_code",
                "normal_exit_history_active", "normal_exit_history_active_with_cancel",
            )
            head["recovering"] = ref.operation_id
            tx._db.execute("UPDATE task SET head=? WHERE id=?", (dump_json(head), resolved["task_pk"]))

    exit_state = native_process.ProcessExit.UNKNOWN if guard == "writer_unknown" else native_process.ProcessExit.EXITED
    writer_calls = []
    observe_calls = []

    def fake_writer_state(identity):
        writer_calls.append(identity)
        return exit_state

    def fake_observe_history(item, *, remaining=()):
        observe_calls.append(dict(item))
        with service._registry:
            if dict(item).get("process_terminal"):
                service._history_process_seen.add(ref)

    monkeypatch.setattr(native_process, "native_writer_state", fake_writer_state)
    monkeypatch.setattr(service, "_observe_history", fake_observe_history)
    service._recheck_exited_writers()

    with state.read() as db:
        row = select_operation(db, ref.task_id)
        cap_state = row["capacity_state"]
        first_revision, first_epoch = row["revision"], row["owner_epoch"]

    eligible_guards = {
        "eligible_closed",
        "eligible_closed_no_history",
        "eligible_closed_rpc_timeout",
        "eligible_open_current_epoch",
        "eligible_explicit_json_null_active_history",
        "normal_exit_history_active_with_cancel",
    }
    if guard in eligible_guards:
        assert row["active"] == 0
        assert row["terminal_kind"] == "interrupted"
        assert cap_state == "released"
        basis = load_json(row["terminal_basis"])
        assert basis["source"] == "process"
        if normal_exit:
            assert "controller_terminated" not in basis["source_ref"]
        else:
            assert basis["source_ref"]["controller_terminated"] is True
        assert len(writer_calls) == 1
        assert observe_calls == []

        writer_calls.clear()
        service._writer_exit_index = 0
        service._recheck_exited_writers()
        assert writer_calls == []
        if guard in ("eligible_open_current_epoch", "normal_exit_history_active_with_cancel"):
            # Unclosed process-terminal Codex turns remain eligible for one late-answer history observation.
            assert len(observe_calls) == 1 and observe_calls[0]["process_terminal"] == 1
            observe_calls.clear()
            service._writer_exit_index = 0
            service._recheck_exited_writers()
            assert observe_calls == [] and writer_calls == []
        else:
            assert observe_calls == []
        with state.read() as db:
            after = select_operation(db, ref.task_id)
            assert (after["revision"], after["owner_epoch"], after["terminal_kind"], after["capacity_state"]) == (
                first_revision, first_epoch, "interrupted", "released",
            )
    else:
        assert row["active"] == 1
        assert row["terminal_kind"] is None
        assert cap_state == ("held_unknown" if guard == "prompt_phase_unknown" else "held")
        assert observe_calls == []
        # SQL parity: excluded guards should not even invoke native_writer_state, except writer_unknown.
        assert len(writer_calls) == (1 if guard == "writer_unknown" else 0)
        if guard in ("stale_open_epoch", "missing_unconfirmed_code"):
            # Because the open turn was not prematurely marked interrupted, a late native completed recovery succeeds.
            with state.write() as tx:
                tx.record_terminal(ref, TerminalEvidence("completed", binding, {
                    "source": "codex", "event": "thread/turns/list", "native_state": "completed",
                }), outcome="succeeded")
            with state.read() as db:
                completed = select_operation(db, ref.task_id)
                assert completed["terminal_kind"] == "completed" and completed["capacity_state"] == "released"


@pytest.mark.parametrize("history_mode", ["unconfirmed", "absent", "rpc_timeout"])
def test_codex_closed_orphan_recovery_skips_history_and_releases_slot(state, service, monkeypatch, history_mode):
    from uuid import uuid4

    from chancery.native import process as native_process
    from chancery.state.modeb_schema import dump_json, load_json
    from chancery.state.modeb_store import NativeBinding, WriteEvidence
    from chancery.tasks import observations

    plan = ds.new_delegation(DelegationContext(), False, 2, None, "workspace", {})
    ref = reserve(state, "codex", plan, request_key=f"closed-orphan-ad4d2be6-{history_mode}")
    writer_id = {"pid": 999999, "pgid": 999999, "birth": "1:1", "scope": "darwin:old-boot", "host": "same-host"}
    with state.leases.try_acquire("task", ref.task_id, owner_id="writer") as lease:
        with state.write() as tx:
            owner = tx.claim_owner(ref.task_id, 0, lease=lease)
            binding = NativeBinding(
                home="/tmp/codex-home", session_id=str(uuid4()), connection_id="conn-1",
                owner_epoch=owner.epoch, prompt_seq=1, native_turn_id="native-turn-1",
                client_user_message_id="msg-1", writer_process_identity=writer_id,
            )
            ref = tx.bind_turn(ref, binding, {}, lease=lease)
            resolved = tx._resolve(ref, turn=True)
            row = select_operation(tx._db, ref.task_id)
            prompt = tx.begin_action(ref, "prompt", f"prompt:{resolved['op_pk']}", "a" * 64, lease=lease, intent={})
            armed = tx.arm(prompt, lease=lease).action
            tx.record_write(armed, WriteEvidence("sent", 2, "written"), lease=lease)
            facts = load_json(row["facts"])
            facts["retirement"] = {
                "state": "closed",
                "cleanup": {
                    "controller_terminated": True, "process_exited": True,
                    "process_group_exited": True, "resources_released": True,
                },
            }
            tx._db.execute("UPDATE operation SET facts=? WHERE id=?", (dump_json(facts), resolved["op_pk"]))
            progress = load_json(row["progress"] or "{}")
            if history_mode == "unconfirmed":
                progress.setdefault("stage", {})["native_history"] = {
                    "code": "native_history_terminal_unconfirmed", "method": "thread/turns/list", "owner_epoch": 1,
                }
            elif history_mode == "rpc_timeout":
                progress.setdefault("stage", {})["native_history"] = {
                    "code": "native_rpc_timeout", "method": "thread/turns/list", "owner_epoch": 1,
                }
            tx._db.execute("UPDATE turn SET progress=? WHERE op=?", (dump_json(progress), resolved["op_pk"]))
            head = load_json(row["head"])
            head["closed"] = True
            head["recovering"] = ref.operation_id
            tx._db.execute("UPDATE task SET head=? WHERE id=?", (dump_json(head), resolved["task_pk"]))

    monkeypatch.setattr(observations, "read_original_history", lambda *a, **kw: pytest.fail("history read attempted on closed task"))
    monkeypatch.setattr(native_process, "native_writer_state", lambda _identity: native_process.ProcessExit.EXITED)
    with state.leases.try_acquire("task", ref.task_id, owner_id="recovery") as lease:
        service._recover_orphan(ref, lease)

    with state.read() as db:
        row = select_operation(db, ref.task_id)
        assert row["active"] == 0
        assert row["terminal_kind"] == "interrupted"
        assert row["capacity_state"] == "released"


@pytest.mark.parametrize(("origin", "status"), [
    ("user_attached", "active"), ("user_owned", "active"), ("chancery_created", "taken_over"),
])
def test_grok_failed_startup_respects_session_ownership(state, origin, status, monkeypatch):
    from types import SimpleNamespace

    from chancery.native import grok
    from chancery.tasks.modeb_controller import ModeBController

    plan = ds.new_delegation(DelegationContext(), False, 2, None, "workspace", {})
    ref = reserve(state, "grok", plan | {"origin": origin, "state": status})
    with state.write() as tx:
        assert tx.fail_unarmed_prompt(ref, "startup_cancel")
    monkeypatch.setattr(grok, "delete_session", lambda *a, **kw: pytest.fail("unexpected session deletion"))
    adapter = SimpleNamespace(session_id="session", session_start_method="session/new", argv=["grok"], env={})
    controller = SimpleNamespace(state=state, task_id=ref.task_id, current=ref, _verify_lease=lambda: None,
                                 native=SimpleNamespace(adapter=adapter))
    assert not ModeBController._delete_grok_session(controller, "session", startup=True)


@pytest.mark.parametrize(("origin", "status"), [
    ("chancery_created", "taken_over"), ("user_attached", "active"),
])
def test_grok_local_close_respects_takeover_and_startup_origin(state, origin, status):
    plan = ds.new_delegation(DelegationContext(), False, 2, None, "workspace", {})
    ref = _finish(state, reserve(state, "grok", plan | {"origin": origin}), "grok", answer=None)
    with state.write() as tx:
        row = select_operation(tx._db, ref.task_id)
        ds._save(tx, row, plan | {"origin": "chancery_created", "state": status})
        link = ds.session_link(select_operation(tx._db, ref.task_id))
        assert link.origin == origin and not link.close_effect()["archive_native_session"]
        assert tx.close_local(ref)
