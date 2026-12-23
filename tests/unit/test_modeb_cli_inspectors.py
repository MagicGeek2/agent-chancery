"""Exercise local CLI contracts against real Mode B state and its committed WAL."""

from contextlib import closing, contextmanager, nullcontext
from datetime import UTC, datetime
from hashlib import sha256
import json
import os
import sqlite3
from types import SimpleNamespace
from uuid import uuid4

import pytest

from chancery.tasks import modeb as tasks
from chancery.agents import api_channels, probe, provider_bindings, quota_service, read_inventory
from chancery.api import stdio
from chancery.api.modeb_info import entry_key, program_key
from chancery.cli import main
from chancery.common import ToolError
from chancery.feedback._snapshot import Evidence
from chancery.native import encode
from chancery.permissions.modeb import CallbackCapture
from chancery.policy import store as policy_store
from chancery.policy.selection import RouteBinding
from chancery.policy.store import POLICY_LEASE, publish_policy, read_file
from chancery.state import DATABASE, _flock_try
from chancery.state.generation import open_state
from chancery.state.modeb_schema import read_meta
from chancery.state.modeb_store import (
    AdmissionKey, AuditCall, DeliveryReceipt, NativeBinding, RecipientProof, ReserveRequest,
    SchedulingCaller, Subscription, TerminalEvidence, UsageUnit, WriteEvidence, prepare_answer,
)
from chancery.usage import collector


DAY = int(datetime(2026, 1, 12, tzinfo=UTC).timestamp()) * 1_000_000
SECOND = 1_000_000


@pytest.fixture
def state(tmp_path):
    with open_state(tmp_path / "state") as state:
        yield state


def _tree(root):
    return {path.relative_to(root): (path.stat().st_mtime_ns, path.read_bytes() if path.is_file() else None)
            for path in (root, *root.rglob("*"))}


def _run(capsys, command, root, *args, status=0):
    result = main([*command.split(), "--state-dir", str(root), *map(str, args)])
    captured = capsys.readouterr()
    assert result == status, captured.err
    if status == 0:
        assert not captured.err
    return captured


def _report(capsys, command, root, *args):
    return json.loads(_run(capsys, command, root, *args, "--json").out)


def _read_only(capsys, command, root, *args, as_json=True):
    before = _tree(root)
    result = _report(capsys, command, root, *args) if as_json else _run(capsys, command, root, *args).out
    assert _tree(root) == before
    return result


def _publish(state, extra):
    current = read_file(state.root)
    return publish_policy(state, current.data + extra, expected_revision=current.revision, source="policy_edit")


def _assert_policy_publication_locked(root):
    fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    try:
        assert not _flock_try(fd)
    finally:
        os.close(fd)


def _reserve(state, name, workspace, *, provider="kimi", stamp=DAY, host="claude", task=None, label=None):
    kind = "dispatch" if task is None else "followup"
    call = AuditCall(name, f"{host}-client", kind, identity={"caller_family": host, "host": host},
                     timing={"v": 1, "received_ns": stamp * 1000, "elapsed_us": 2500})
    key = AdmissionKey(provider, kind, name, sha256(name.encode()).hexdigest(), 1)
    request = ReserveRequest(key, str(workspace), "project", "fixture prompt", task_id=task or name,
                             accepted_us=stamp, audit=call, selection={"route_id": "default", "label": label},
                             startup={"label": label}, caller=SchedulingCaller(host, f"{host}-caller", "session"))
    with state.write() as tx:
        ref = state.admission_store.reserve(request, tx=tx).ref
        assert tx.publish_call_audit(name, {"v": 1, "is_error": False, "frame_bytes": 200}) > 0
    return ref


@contextmanager
def _bind(state, ref, *, home="fixture-home", sequence=1, invocation=None, phase=None, program=None):
    with state.read() as db:
        epoch = db.execute("SELECT owner_epoch FROM task WHERE task_id=?", (ref.task_id,)).fetchone()[0]
        previous = db.execute("SELECT session_scope FROM task WHERE task_id=?", (ref.task_id,)).fetchone()[0]
    session = json.loads(previous)[2] if previous else str(uuid4())
    conn = f"native-{ref.operation_id}"
    native = NativeBinding(str(home), session, conn, epoch + 1, sequence, f"turn-{ref.operation_id}")
    fields = {name: {"value": value, "source": "native_readback", "level": "server_reported", "observed_us": DAY,
                     "native_ref": {"operation_id": ref.operation_id, "connection_id": conn}}
              for name, value in {"model": "fixture-model", "reasoning_effort": "high", "service_tier": "normal"}.items()}
    if program is not None:
        fields["program"] = {**fields["model"], "value": program}
    with state.leases.try_claim(ref.task_id, "owner") as claim, state.leases.try_acquire(
        "task", ref.task_id, claim=claim,
    ) as lease:
        with state.write(task=ref.task_id) as tx:
            tx.claim_owner(ref.task_id, epoch, lease=lease)
            bound = tx.bind_turn(ref, native, {"effective": fields}, lease=lease)
            if phase:
                prompt = tx.begin_action(bound, "prompt", "prompt", "a" * 64, lease=lease, intent={},
                                         invocation_id=invocation)
                armed = tx.arm(prompt, lease=lease).action
                tx.record_write(armed, WriteEvidence(phase, 8, "fixture_write"), lease=lease)
        yield bound, native, lease


def _permission(state, ref, native, *, stamp, rpc=7):
    frame = {"jsonrpc": "2.0", "id": rpc, "method": "session/request_permission", "params": {
        "sessionId": native.session_id, "toolCall": {"toolCallId": "tool-1", "title": "Open fixture"},
        "options": [{"optionId": "allow", "kind": "allow_once", "name": "Allow"}],
    }}
    capture = CallbackCapture(ref, native, 8, encode(frame), frame, "workspace")
    with state.write(task=ref) as tx:
        review = capture.record(tx)
        assert review is not None
        state.notification_store.publish_event(tx, ref, "needs_interaction", f"{review.request_id}:1",
                                               {"request_id": review.request_id, "generation": 1}, recorded_us=stamp)
    return review


def test_modeb_agents_probe_list_and_user_fields(state, tmp_path, monkeypatch, capsys):
    home, program = tmp_path / "codex-home", tmp_path / "codex"
    home.mkdir()
    program.touch(mode=0o700)
    monkeypatch.setenv("PATH", str(tmp_path))
    card = {"app_type": "codex", "card_id": "local-card-17", "name": "Fixture Account Card", "db_is_current": True}
    tracks = []
    routes = {}

    def program_probe(route, _env, _deadline, **kwargs):
        routes[route.family] = route
        if route.path == str(program):
            return probe.Probe("9.8.7", "ok", {"status": "logged_in", "method": "oauth"})
        return probe.Probe(None, "missing", None)

    def cards_probe(**kwargs):
        tracks.append(kwargs)
        return {"status": "ok", "cards": [card], "app_version": "4.1.2", "user_version": 3}

    monkeypatch.setattr(probe, "probe_route", program_probe)
    monkeypatch.setattr(probe, "read_cards", cards_probe)
    monkeypatch.setattr(provider_bindings, "cc_switch_stamps", lambda _: {"db": {"mtime_ns": 123}})
    monkeypatch.setattr(provider_bindings, "read_cards", lambda **kw: {"status": "ok", "cards": [card]})
    root = state.root
    assert not _read_only(capsys, "agents list", root)["inventory_present"]
    settings_args = ("--codex-binary", program, "--codex-home", home)
    first = json.loads(_run(capsys, "agents probe", root, *settings_args).out)
    assert not tracks and first["settings"]["cc_switch_consent"] == "unset"
    result = json.loads(_run(capsys, "agents probe", root, *settings_args, "--cc-switch", "yes").out)
    route = routes["codex"]
    codex = next(entry for entry in result["entries"] if entry["family"] == "codex")
    assert codex["entry_id"] == route.entry_id and codex["programs"][0]["version"] == "9.8.7"
    assert codex["auth"]["status"] == "logged_in"
    fp = api_channels.channel_fingerprint(state.generation.state_root_id, "codex", "cc_switch",
                                          "codex:" + card["card_id"])
    assert codex["cc_switch"]["value"] == [
        {"app_type": "codex", "category": None, "db_is_current": True, "card_fp": fp, "card_short_id": fp[:10]},
    ]
    assert result["settings"]["cc_switch_app_version"] == "4.1.2"
    assert len(tracks) == 1
    with state.read() as db:
        entry = read_meta(db, "inventory", entry_key(route))
        assert entry["settings"] == {
            "family": "codex", "home": str(home.resolve()), "profile": "", "role": "callee", "alias": None,
            "note": None, "cc_switch": codex["cc_switch"], "model_preferences": None, "user_fields": [],
        }
        observed = read_meta(db, "inventory", program_key(route))
        assert observed["status"] == "ok" and observed["settings"]["path"] == str(program)
        assert observed["settings"]["auth"]["status"] == "logged_in"
        config = read_meta(db, "inventory", "config/settings")
        consent_version = config["settings"]["consent_at"]
        assert config["settings"]["cc_switch_versions"] == [{"app_version": "4.1.2", "user_version": 3}]

    identity = ("--entry", route.entry_id)
    alias_report = json.loads(_run(capsys, "agents alias", root, *identity, "--set", "Fixture Local Alias").out)
    assert alias_report == {"entry_id": route.entry_id, "status": "updated", "field": "alias"}
    for private in (str(home.resolve()), str(program), "Fixture Local Alias", card["name"]):
        assert "contains a private" in _run(capsys, "agents note", root, *identity, "--set", private, status=1).err
    _run(capsys, "agents note", root, *identity, "--set", "Can review Python changes")
    _run(capsys, "agents alias", root, *identity, "--stale")
    task = _reserve(state, "codex-success", tmp_path, provider="codex")
    launched = {"entry_id": route.entry_id, "path": str(program), "mode": "stdio"}
    with _bind(state, task, home=home.resolve(), program=launched, phase="sent",
               invocation="codex-success") as (ref, native, _lease), state.write() as tx:
        tx.record_terminal(ref, TerminalEvidence("completed", native, {"source": "native"}, DAY + 5 * SECOND),
                           outcome="succeeded", answer=prepare_answer("completed fixture"))
        tx._db.execute("""
            UPDATE action SET intent=json_set(json_remove(intent,'$.invocation_id'),
                                              '$.legacy',json_object('invocation_id','codex-success'))
            WHERE scope_key=?
        """, (f"prompt:{ref.operation_id}",))
    with state.read() as db:
        settings = read_meta(db, "inventory", entry_key(route))["settings"]
        assert (settings["alias"], settings["note"]) == ("Fixture Local Alias", "Can review Python changes")
    listed = _read_only(capsys, "agents list", root)
    entry = next(entry for entry in listed["entries"] if entry["entry_id"] == route.entry_id)
    assert entry["note"]["value"] == "Can review Python changes"
    assert entry["alias"]["stale"] is True and entry["alias"]["confirmed_at"] == entry["alias"]["observed_at"]
    assert entry["last_success_at"] == {"value": "2026-01-12T00:00:05.000000Z", "source": "task_records",
                                        "observed_at": "2026-01-12T00:00:05.000000Z"}
    assert entry["programs"][0]["last_success_at"] == entry["last_success_at"]
    bound = read_inventory(state, include_success=True, success_connection="claude-client")
    saved = next(row for row in bound["entries"] if row["entry_id"] == route.entry_id)
    assert saved["programs"][0]["last_success_at"] == {**entry["last_success_at"], "source": "bound_native"}
    table = _read_only(capsys, "agents list", root, as_json=False)
    assert "Alias: Fixture Local Alias (confirmation needed)" in table
    assert f"CC Switch: {fp[:10]} (DB current)" in table
    assert card["name"] not in table and card["card_id"] not in table
    assert "Note: Can review Python changes" in table

    _run(capsys, "agents alias", root, *identity, "--clear")
    _run(capsys, "agents note", root, *identity, "--clear")
    _run(capsys, "agents probe", root, *settings_args, "--cc-switch", "no")
    assert len(tracks) == 1
    assert probe.consent_snapshot(state, "yes")[1] != consent_version
    assert probe.record_probes(state, {"codex": route}, {}, datetime.now(UTC).isoformat(), source="cli_probe",
                               cards=cards_probe(), consent_version=consent_version) is None
    with state.read() as db:
        assert read_meta(db, "inventory", "config/settings")["settings"]["cc_switch_versions"] == []
        entry = read_meta(db, "inventory", entry_key(route))["settings"]
        assert entry["alias"] is entry["note"] is entry["cc_switch"] is None
        assert not entry["user_fields"]


def test_modeb_agents_edits_published_inventory_using_the_escaped_entry_key(state, capsys):
    route = SimpleNamespace(entry_id="profile/special:值")
    with state.write() as tx:
        tx.put_meta("inventory", entry_key(route), {
            "v": 1, "provider": "dsh", "entry_id": route.entry_id, "source": "setup", "observed_us": DAY,
            "settings": {"family": "dsh", "home": "test-home", "role": "callee", "profile": "acp", "alias": "Old",
                         "note": None, "model_preferences": {"model": "fixture"}, "cc_switch": None, "user_fields": []},
        })
    _run(capsys, "agents alias", state.root, "--entry", route.entry_id, "--set", "New")
    [entry] = _read_only(capsys, "agents list", state.root)["entries"]
    assert entry["alias"]["value"] == "New" and entry["model_preferences"] == {"model": "fixture"}
    assert "Unknown inventory entry" in _run(capsys, "agents note", state.root, "--entry", "unknown", "--clear",
                                              status=1).err


def test_modeb_agents_probe_stales_prior_same_family_aliases(state, tmp_path, monkeypatch, capsys):
    route_program = tmp_path / "codex"
    route_program.touch(mode=0o700)
    monkeypatch.setattr(probe, "probe_route", lambda *_args, **_kwargs: probe.Probe("1.2.3", "ok", None))
    root = state.root
    old_home, new_home = (tmp_path / name for name in ("old-home", "new-home"))

    def run_probe(home):
        return json.loads(_run(capsys, "agents probe", root, "--codex-binary", route_program,
                               "--codex-home", home).out)

    first = run_probe(old_home)
    old = next(row for row in first["entries"] if row["family"] == "codex")
    other = next(row for row in first["entries"] if row["family"] == "kimi")
    for entry in (old, other):
        _run(capsys, "agents alias", root, "--entry", entry["entry_id"], "--set", "Fixture Alias")
    before = {row["entry_id"]: row for row in _read_only(capsys, "agents list", root)["entries"]}
    after = {row["entry_id"]: row for row in run_probe(new_home)["entries"]}
    assert sum(row["family"] == "codex" for row in after.values()) == 2
    assert after[old["entry_id"]]["alias"] == {**before[old["entry_id"]]["alias"], "stale": True}
    assert after[other["entry_id"]]["alias"] == before[other["entry_id"]]["alias"]


def test_modeb_quota_reads_policy_and_ledger_windows(state, tmp_path, capsys):
    policy = _publish(state, b"\n[delegation.budget.dsh]\nmax_runs_5h=4\nmax_tokens_5h=100\nmax_tokens_24h=100\n")
    now = int(datetime.now(UTC).timestamp()) * SECOND
    task = _reserve(state, "quota-task", tmp_path, provider="dsh")
    with _bind(state, task) as (ref, _native, _lease), state.write() as tx:
        for key, age, total in (("recent", 10, 50), ("older", 6 * 3600, 20), ("stale", 25 * 3600, 100)):
            tx.apply_usage(UsageUnit("fixture", key, "unit", "native", "settled", 1, {"total": total},
                                     ref=ref, native_us=now - age * SECOND))

    result = _report(capsys, "quota", state.root, "--provider", "dsh", "--provider", "dsh")
    quota = result["quotas"]["dsh"]
    assert quota["basis"] == "configured_budget"
    assert {window["slot"]: window["remaining_percent"] for window in quota["groups"][0]["windows"]} == {
        "runs_5h": 75, "tokens_5h": 50, "tokens_24h": 30,
    }
    expected_keys = {
        "quotas", "quota_alerts", "resources", "capacity_calibration", "allocation_recommendations", "api_channels",
        "subscription_tags", "subscription_economics", "pacing", "spillover_active", "provider_bindings",
    }
    assert expected_keys <= set(result) <= (expected_keys | {"lead_quota_alert"})
    assert result["provider_bindings"]["dsh"]["billing_model"] == "payg"
    assert "50.00% remaining" in _run(capsys, "quota", state.root, "--provider", "dsh").out
    with state.read() as db:
        assert read_meta(db, "policy", "current")["sha256"] == policy.revision
    path = state.root / "policy.toml"
    path.write_bytes(path.read_bytes() + b"\n# changed outside the policy command\n")
    failed = _run(capsys, "quota", state.root, "--provider", "dsh", "--json", status=1)
    assert "does not match the published revision" in failed.err


@pytest.mark.parametrize("release", [True, False])
def test_modeb_quota_policy_lease_has_a_bounded_retry(state, monkeypatch, release):
    service = quota_service.QuotaService({"kimi": object()}, RouteBinding(), state=state)
    delays = []

    def wait(seconds):
        delays.append(seconds)
        if release:
            held.release()

    monkeypatch.setattr(quota_service, "monotonic", lambda: sum(delays))
    monkeypatch.setattr(quota_service, "sleep", wait)
    held = state.leases.try_acquire("policy", POLICY_LEASE)
    with held:
        if release:
            with service._authorized("kimi"):
                assert state.leases.try_acquire("policy", POLICY_LEASE) is None
            assert delays == [.01]
        else:
            with pytest.raises(ToolError) as error, service._authorized("kimi"):
                pytest.fail("Quota authorization ran while the policy lease was held")
            assert error.value.details["reason"] == "policy_busy"
            assert sum(delays) == pytest.approx(.1)


def test_modeb_ps_reads_policy_under_publication_lock(state, monkeypatch, capsys):
    from chancery.tasks import ps

    load = ps.load_policy_snapshot
    inspected = []

    def read_policy(root, db):
        _assert_policy_publication_locked(root)
        inspected.append(db is not None)
        return load(root, db)

    monkeypatch.setattr(ps, "load_policy_snapshot", read_policy)
    _read_only(capsys, "ps", state.root)
    assert inspected == [True]


def test_ps_requires_wal_on_modeb_roots(tmp_path, capsys):
    with closing(open_state(tmp_path / "state")) as state:
        root = state.root
    with closing(sqlite3.connect(root / "store" / DATABASE)) as db:
        assert db.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
    before = _tree(root)
    failure = _run(capsys, "ps", root, "--json", status=1)
    assert "State database is not in WAL mode" in failure.err
    assert _tree(root) == before


def test_modeb_ps_filters_history_and_checks_live_capacity(state, tmp_path, capsys):
    root, workspace = state.root, tmp_path / "project"
    child, sibling = workspace / "child", tmp_path / "project-other"
    child.mkdir(parents=True)
    sibling.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(workspace, target_is_directory=True)
    _publish(state, b"\n[delegation]\nmax_active=3\n[delegation.concurrency]\nmax_open=4\n"
                    b"[delegation.concurrency.providers.kimi]\nmax_active=1\nfirst_session_burst=1\n")
    finished = _reserve(state, "finished", child, provider="dsh")
    with _bind(state, finished) as (ref, native, _lease), state.write() as tx:
        tx.record_terminal(ref, TerminalEvidence("completed", native, {"source": "native"}, DAY + 192 * SECOND),
                           outcome="succeeded", answer=prepare_answer("fixture answer"))
    uncertain = _reserve(state, "uncertain", sibling, provider="codex", stamp=DAY + 10 * SECOND)
    with _bind(state, uncertain, invocation="uncertain", phase="unknown"):
        pass
    pending = _reserve(state, "pending", child, stamp=DAY + 20 * SECOND, label="Approve\nprivate workspace")
    with _bind(state, pending, invocation="pending", phase="sent") as (ref, native, lease):
        review = _permission(state, ref, native, stamp=DAY + 21 * SECOND)
        with state.write() as tx:
            assert tx.pause_capacity(ref, review.request_id, 1, lease=lease, kind="permission")

        live = _read_only(capsys, "ps", root)
        slots = live["slots"]
        assert {key: slots[key] for key in ("limit", "active", "available", "waiting", "open", "max_open",
                                           "uncertain", "over_limit")} == {
            "limit": 3, "active": 1, "available": 2, "waiting": 1, "open": 2, "max_open": 4,
            "uncertain": 1, "over_limit": False,
        }
        assert slots["providers"]["kimi"] == {
            "limit": 1, "active": 0, "waiting": 1, "uncertain": 0, "open": 1, "burst": 1,
            "regular_available": 1, "burst_available": 1, "caller_active": None, "caller_granularity": None,
            "eligible_now": True, "blocked_by": [], "over_limit": False,
        }
        approval, unknown = live["tasks"]
        assert approval == {
            "task_id": pending.task_id, "operation_id": pending.operation_id, "turn_id": ref.turn_id, "provider": "kimi",
            "label": "Approve\nprivate workspace", "workspace": str(child), "caller_family": "claude",
            "state": "waiting_for_approval", "attention": "waiting_for_approval",
            "model": "fixture-model", "reasoning_effort": "high", "elapsed_seconds": approval["elapsed_seconds"],
            "slot_state": "interaction_wait", "caller_granularity": "session",
        }
        assert approval["elapsed_seconds"] > 0
        assert (unknown["attention"], unknown["slot_state"]) == ("send_unconfirmed", "executing")
        assert [task["task_id"] for task in _read_only(capsys, "ps", root, "--workspace", alias)["tasks"]] == ["pending"]
        assert _read_only(capsys, "ps", root, "--workspace", tmp_path / "pro")["tasks"] == []
        [newest] = _read_only(capsys, "ps", root, "--all", "--limit", 1)["tasks"]
        assert newest["task_id"] == pending.task_id and newest["slot_state"] == "interaction_wait"
        history = _read_only(capsys, "ps", root, "--all", "--provider", "dsh")["tasks"]
        assert [(task["state"], task["attention"], task["slot_state"], task["elapsed_seconds"]) for task in history] == [
            ("completed", None, "released", 192),
        ]
        table = _read_only(capsys, "ps", root, "--all", as_json=False)
        assert "slots: 1/3 active (1 uncertain, 2 available)" in table
        assert "open: 2/4 (1 waiting)" in table
        assert "MODEL/EFFORT" in table and "CALLER GRANULARITY" in table
        assert "fixture-model/high" in table and "3m12s" in table and "Approve\nprivate workspace" not in table

    expired = _read_only(capsys, "ps", root)
    assert expired["slots"]["active"] == 2 and expired["slots"]["waiting"] == 0
    assert expired["tasks"][0]["slot_state"] == "executing"


def test_modeb_ps_without_pools_reports_question_and_uses_history_default(state, tmp_path, capsys):
    first = _reserve(state, "question", tmp_path)
    with _bind(state, first) as (ref, native, _lease), state.write() as tx:
        question = {"jsonrpc": "2.0", "id": 7, "method": "elicitation/create", "params": {}}
        tx.record_interaction(ref, part="request", body=encode(question), seq=1, generation=1, conn=native.connection_id,
                              method=question["method"], rpc=question["id"], binding={"kind": "question"})
    for index in range(20):
        _reserve(state, f"task-{index:02}", tmp_path, stamp=DAY + index + 1)
    data = _read_only(capsys, "ps", state.root)
    assert data["slots"] == {"limit": None, "active": 21, "uncertain": 0, "available": None}
    assert data["tasks"][-1]["attention"] == "waiting_for_user"
    assert "slot_state" not in data["tasks"][-1]
    assert len(_read_only(capsys, "ps", state.root, "--all")["tasks"]) == 20
    assert len(_read_only(capsys, "ps", state.root, "--all", "--limit", 100)["tasks"]) == 21


def test_modeb_review_projects_durable_calls_approvals_and_notifications(state, tmp_path, capsys):
    workspace = tmp_path / "project"
    ref = _reserve(state, "main", workspace)
    notifications = state.notification_store
    with state.write() as tx:
        ticket = notifications.subscribe(tx, Subscription(ref, "main", "claude-client", "claude", "recipient", "session",
                                                           session="client-session"))

    with _bind(state, ref) as (first, native, lease):
        request = _permission(state, first, native, stamp=DAY + 3 * SECOND)
        with state.write(task=first) as tx:
            reply = tx.begin_reply(request, encode({"jsonrpc": "2.0", "id": 7,
                "result": {"outcome": {"outcome": "selected", "optionId": "allow"}}}), lease=lease)
            armed = tx.arm(reply, lease=lease).action
            tx.record_write(armed, WriteEvidence("sent", 100, "native_write", recorded_us=DAY + 5 * SECOND), lease=lease)
            cancel = AuditCall("cancel", "claude-client", "cancel", ref=first, identity={"caller_family": "claude"},
                               timing={"received_ns": (DAY + 6 * SECOND) * 1000, "elapsed_us": 7500})
            tx.insert_call_audit(cancel)
            tx.begin_action(first, "cancel", "cancel", "b" * 64, intent={}, lease=lease, invocation_id="cancel")
            tx.publish_call_audit("cancel", {"is_error": False, "frame_bytes": 64})
            tx.record_terminal(first, TerminalEvidence("interrupted", native, {"source": "native"}, DAY + 7 * SECOND),
                               outcome="failed")
    notices = {notice.event_key: notice for notice in notifications.list_pending(ticket=ticket)}
    recipient = RecipientProof("claude", "claude-client", "client-session")
    for key in ("needs_interaction", "failed"):
        notice_id = notices[key].notification_id
        with state.leases.try_acquire("host", f"delivery:{notice_id}") as lease, state.write() as tx:
            claim = notifications.claim_delivery(tx, notice_id, recipient, lease=lease)
            receipt = DeliveryReceipt(0, 100, False, zero_effect=True) if key == "failed" else DeliveryReceipt(7, 100, False)
            assert notifications.record_delivery(tx, claim, receipt, lease=lease) in ("not_sent", "delivery_unknown")

    followup = _reserve(state, "second-call", workspace, stamp=DAY + 10 * SECOND, task=first.task_id, host="kimi")
    with _bind(state, followup, sequence=2) as (second, native, _lease):
        _permission(state, second, native, stamp=DAY + 12 * SECOND)
        with state.write() as tx:
            notifications.subscribe(tx, Subscription(second, "second-call", "kimi-client", "kimi", "pending", "pending"))
            tx.insert_call_audit(AuditCall("failed-result", "kimi-client", "result", ref=second,
                                          identity={"caller_family": "kimi"}, timing={"elapsed_us": 12750}))
            tx.publish_call_audit("failed-result", {"is_error": True, "stage": "tool", "code": "invalid_cursor",
                                                   "frame_bytes": 124}, classification="failure",
                                  failure_ns=(DAY + 20 * SECOND) * 1000)
            tx.insert_call_audit(AuditCall("audit-failure", "kimi-client", "info", ref=second,
                                          identity={"caller_family": "kimi"},
                                          timing={"received_ns": (DAY + 19 * SECOND) * 1000}))
            tx.publish_call_audit("audit-failure", {"is_error": False, "stage": "catalog_probe",
                                                   "code": "native_catalog_timeout", "reason": "native_catalog_timeout"},
                                  classification="failure", failure_ns=(DAY + 19 * SECOND) * 1000)
            for tool, stage in (("codex_stop", "host"), ("agent_program_probe", "inventory"),
                                ("quota_probe", "quota_probe")):
                stamp = (DAY + 21 * SECOND) * 1000
                tx.insert_call_audit(AuditCall(tool, "internal", tool, ref=second,
                                               timing={"received_ns": stamp, "elapsed_us": 999_999}))
                tx.publish_call_audit(tool, {"stage": stage, "code": "internal_failure"},
                                      classification="failure", failure_ns=stamp)
    _reserve(state, "outside", workspace.with_name("project-other"), stamp=DAY + 2 * 86400 * SECOND)

    date = "2026-01-12"
    args = ("--since", date, "--until", date, "--workspace", workspace, "--last-tasks", 1)
    report = _read_only(capsys, "review", state.root, *args)
    assert report["state_root_id"] == state.generation.state_root_id
    assert report["scope"] == {
        "since": date, "until": date, "timezone": "UTC", "workspace_filtered": True,
        "last_calls": None, "last_tasks": 1, "calls": 5, "tasks_with_operations": 1, "missing_tables": [], "undated": {},
    }
    refusal = report["refusals"]
    assert refusal["raw_calls"] == 1 and refusal["groups"][0]["error_code"] == "invalid_cursor"
    assert refusal["missing_evidence"] == 0 and refusal["audit_errors"]["count"] == 1
    evidence, = refusal["groups"][0]["evidence_refs"]
    assert evidence == {"state_root_id": state.generation.state_root_id, "task_id": second.task_id,
                        "operation_id": second.operation_id, "turn_id": second.turn_id, "invocation_id": "failed-result",
                        "caller_family": "kimi", "provider": "kimi",
                        "observed_at": "2026-01-12T00:00:20Z"}
    assert refusal["audit_errors"]["groups"][0]["error_code"] == "native_catalog_timeout"
    assert report["performance"]["directory_timeouts"]["count"] == 1
    per_tool = {group["tool"]: group for group in report["performance"]["groups"]}
    assert set(per_tool) == {"dispatch", "followup", "result", "info", "cancel"}
    assert per_tool["result"]["total_ms"]["p95"] == 12.75 and per_tool["result"]["frame_bytes"]["p95"] == 124
    assert report["lifecycle"]["cancel_or_interrupt"][0]["terminal"] == "interrupted"
    assert report["lifecycle"]["released_by"]["native_terminal"]["count"] == 1
    routes = report["routes"]["groups"]
    assert [(row["caller_family"], row["route_id"], row["followups"]) for row in routes] == [
        ("claude", "default", 0), ("kimi", "default", 1),
    ]
    assert routes[0]["models"][0]["model"] == "fixture-model"
    findings = report["approvals_and_notifications"]
    assert findings["approvals"]["pending"]["count"] == 1
    assert findings["approvals"]["answered"]["response_ms"]["p95"] == 2000
    assert findings["subscriptions"]["pending_binding"]["count"] == 1
    assert all(group["count"] == 1 and group["denominator"] == 2 for group in findings["deliveries"].values())
    limited = _read_only(capsys, "review", state.root, *args, "--last-calls", 1)
    assert limited["scope"]["calls"] == 1 and limited["refusals"]["count"] == 1
    outside = _read_only(capsys, "review", state.root, "--last-tasks", 1)
    assert outside["scope"]["calls"] == 1
    assert outside["routes"]["groups"][0]["evidence_refs"][0]["task_id"] == "outside"
    table = _read_only(capsys, "review", state.root, *args, as_json=False)
    assert "fixture-model" in table and "invalid_cursor" in table and "2000.0 ms" in table


def test_modeb_review_counts_completed_agy_catalog_attempts_in_the_date_window(state, monkeypatch, capsys):
    stamp = (DAY + 5 * SECOND) * 1000
    monkeypatch.setattr(probe.time, "time_ns", lambda: stamp)
    with state.write() as tx:
        probe.AgyProbes._audit_attempt(tx, "pending", "pending", False)
        probe.AgyProbes._audit_attempt(tx, "completed", "pending", False)
        probe.AgyProbes._audit_attempt(tx, "completed", "observed", True)
        probe.AgyProbes._audit_attempt(tx, "timed-out", "pending", False)
        probe.AgyProbes._audit_attempt(tx, "timed-out", "timeout", True)
    with state.read() as db:
        row = db.execute("SELECT timing_json FROM call_audit WHERE invocation_id='completed'").fetchone()
        assert json.loads(row[0]) == {"v": 1, "done_ns": stamp}
        rows = list(Evidence(db).calls())
        assert {row["invocation_id"]: row["is_error"] for row in rows} == {"completed": False, "timed-out": False}
    date = "2026-01-12"
    report = _read_only(capsys, "review", state.root, "--since", date, "--until", date)
    assert report["scope"]["calls"] == 2 and report["scope"]["undated"] == {}
    assert report["refusals"]["count"] == report["refusals"]["missing_evidence"] == 0
    [audit_error] = report["refusals"]["audit_errors"]["groups"]
    assert (audit_error["tool"], audit_error["error_code"]) == ("info", "timeout")
    timeouts = report["performance"]["directory_timeouts"]
    assert (timeouts["count"], timeouts["denominator"]) == (1, 2)


def test_modeb_review_recovers_migrated_action_time_from_legacy_invocation(state, tmp_path):
    task = _reserve(state, "migrated", tmp_path)
    with _bind(state, task) as (ref, _native, lease), state.write() as tx:
        audit = AuditCall("legacy-cancel", "claude-client", "cancel", ref=ref)
        tx.insert_call_audit(audit)
        tx.begin_action(ref, "cancel", "cancel", "a" * 64, intent={}, lease=lease, invocation_id=audit.invocation_id)
        # Mode B migration retains the legacy action's target and audit payloads.
        stamp = "2026-01-12T00:00:05Z"
        tx._db.execute("UPDATE action SET intent=? WHERE kind='cancel'", (
            json.dumps({"v": 1, "legacy_scope": "cancel", "legacy": {"invocation_id": audit.invocation_id}}),
        ))
        tx._db.execute("UPDATE call_audit SET output_json=? WHERE invocation_id=?", (
            json.dumps({"received_at": stamp, "is_error": False}), audit.invocation_id,
        ))
    with state.read() as db:
        [action] = Evidence(db).actions()
    assert action["created_at"] == stamp


@pytest.mark.parametrize("command", ["agents list", "ps", "review"])
def test_modeb_offline_inspectors_do_not_create_sidecars(tmp_path, capsys, command):
    with open_state(tmp_path / "state") as state:
        root = state.root
    assert not any(path.name.endswith(("-wal", "-shm")) for path in (root / "store").iterdir())
    _read_only(capsys, command, root)


@pytest.mark.parametrize("matches_publication", [True, False])
def test_modeb_serve_checks_published_policy_before_probing(tmp_path, monkeypatch, capsys, matches_publication):
    with open_state(tmp_path / "state") as state:
        root = state.root
    if not matches_publication:
        path = root / "policy.toml"
        path.write_bytes(path.read_bytes() + b"\n# unapproved edit\n")
    probed = []
    load = policy_store.load_policy_snapshot
    inspected = []

    def read_policy(root, db):
        _assert_policy_publication_locked(root)
        inspected.append(db is not None)
        return load(root, db)

    def gather(routes, **options):
        probed.extend(routes)
        return datetime.now(UTC).isoformat(), {}, None

    monkeypatch.setattr(probe, "gather", gather)
    monkeypatch.setattr(policy_store, "load_policy_snapshot", read_policy)
    monkeypatch.setattr(tasks, "ModeBTaskService", lambda *args: SimpleNamespace(usage_wake=None, stopped=None))
    monkeypatch.setattr(collector, "Collector", lambda *args: nullcontext())
    monkeypatch.setattr(stdio, "Server", lambda *args: SimpleNamespace(run=lambda: 0))
    _run(capsys, "serve", root)
    assert inspected == [True]
    assert set(probed) == ({"claude", "codex", "kimi", "dsh", "agy", "grok"} if matches_publication else {"claude"})
