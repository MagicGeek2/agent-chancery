"""Policy simulations against real Mode B admissions, with no access to payloads."""

from contextlib import closing, nullcontext
from hashlib import sha256
import json
import sqlite3

import pytest

from chancery.agents.catalog import ModelCombination, NativeObservation
from chancery.policy.combinations import Combination
from chancery.policy.config import InvalidPolicy, parse_policy
from chancery.policy.impact import project_impact
from chancery.policy.selection import resolve_selection
from chancery.policy.store import inspect_policy_state, policy_snapshot, publish_policy, read_file
from chancery.state.generation import open_state
from chancery.state.modeb_store import AdmissionKey, ReserveRequest
from peers.codex_frames import TURN_ID, completed_steps, history_steps, turn_steps
from peers.control import BINARIES, startup_steps
from tests.contract.mcp_cases import chunk, native_result, prompt
from tests.unit.test_modeb_provider import _acp_answer, _open_acp, _open_codex


def _impact(lab, *args):
    done = lab.cli("policy", "impact", "--state-dir", lab.root, "--json", *args)
    assert done.returncode == 0, done.stderr
    assert "PRIVATE" not in done.stdout
    return json.loads(done.stdout)


def _publish(root, data):
    with closing(open_state(root)) as state:
        publish_policy(state, data, expected_revision=read_file(root).revision, source="policy_edit")


def _kimi(lab, number):
    session = f"fixture-{number}"
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id=session), prompt(session, "work"),
        chunk("kimi", session, "offline result"), native_result("work", stopReason="end_turn"),
        {"gate": "keep"},
    ], connection=number)


@pytest.mark.parametrize(("options", "classification", "status"), [
    ({}, "newly_unresolved", "delegation_unresolved"),
    ({"model": "kimi-code/k3"}, "newly_denied", "delegation_denied"),
    ({"model": "kimi-code/k3-256k"}, "unchanged_allowed", "allowed"),
])
def test_two_roots_match_mcp_admission(default_lab, options, classification, status):
    lab = default_lab
    _kimi(lab, 1)
    original = lab.serve()
    request = dict(instruction="PRIVATE instruction", context="PRIVATE context", label="PRIVATE label", **options)
    accepted = original.dispatch(**request)
    assert accepted.get("status") == "accepted", accepted
    assert original.call("wait", task_id=accepted["task_id"], seconds=5)["business_outcome"] == "succeeded"
    assert original.close() == 0
    data = (lab.root / "policy.toml").read_bytes() + b'\n[delegation]\ndeny=[{provider="kimi",model="kimi-code/k3"}]\n'
    candidate = lab.directory / "candidate.toml"
    candidate.write_bytes(data)
    report = _impact(lab, "--policy-file", candidate)
    assert report["operations"] == _impact(lab, "--deny-provider", "kimi", "--model", "kimi-code/k3")["operations"]
    row, = report["operations"]
    assert row["operation_id"] == accepted["operation_id"]
    assert row["classification"] == classification and row["after"]["status"] == status
    assert sum(report["counts"].values()) == report["counts"][classification] == 1
    default = next(item for item in report["defaults"] if item["provider"] == "kimi")
    assert default["after"]["missing_fields"] == ["model"]

    target = lab.directory / "published"
    _publish(target, data)
    if status == "allowed":
        _kimi(lab, 2)
    service = lab.serve(root=target)
    actual = service.dispatch(**request)
    if status == "allowed":
        assert actual.get("status") == "accepted", actual
        assert service.call("wait", task_id=actual["task_id"], seconds=5)["business_outcome"] == "succeeded"
    else:
        assert actual["code"] == row["after"]["status"] and actual["this_call_may_have_sent"] is False
    assert service.close() == 0


@pytest.mark.parametrize(("denied_model", "classification", "status"), [
    ("kimi-code/k3", "newly_denied", "delegation_denied"),
    ("kimi-code/k3-256k", "unchanged_allowed", "allowed"),
])
def test_followup_reuses_confirmed_model_at_new_admission(default_lab, denied_model, classification, status):
    lab = default_lab

    def plan(number, session, *, resume):
        lab.peers.plan("kimi", [
            *startup_steps("kimi", lab.workspace, session_id=session, resume=resume),
            prompt(session, "work"), chunk("kimi", session, "answer"), native_result("work", stopReason="end_turn")
        ], connection=number)

    request = {"instruction": "PRIVATE followup", "request_key": "continue"}
    plan(1, "first", resume=False)
    plan(2, "first", resume=True)
    original = lab.serve()
    task = original.dispatch("kimi", model="kimi-code/k3")["task_id"]
    assert original.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    second = original.call("followup", task_id=task, **request)
    assert second["status"] == "accepted"
    assert original.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    assert original.close() == 0

    report = _impact(lab, "--deny-provider", "kimi", "--model", denied_model)
    row, first = report["operations"]
    assert first["kind"] == "dispatch" and row["kind"] == "followup"
    assert row["operation_id"] == second["operation_id"]
    assert row["before"]["selected"]["model"] == "kimi-code/k3"
    assert row["classification"] == classification and row["after"]["status"] == status

    plan(3, "second", resume=False)
    target = lab.directory / "replay"
    service = lab.serve(root=target)
    original_task = service.dispatch("kimi", model="kimi-code/k3")["task_id"]
    assert service.call("wait", task_id=original_task, seconds=5)["business_outcome"] == "succeeded"
    data = (target / "policy.toml").read_bytes() + (
        '\n[delegation]\ndeny=[{provider="kimi",model="' + denied_model + '"}]\n').encode()
    _publish(target, data)
    if status == "allowed":
        plan(4, "second", resume=True)
    actual = service.call("followup", task_id=original_task, **request)
    if status == "allowed":
        assert actual.get("status") == "accepted", actual
        assert service.call("wait", task_id=original_task, seconds=5)["business_outcome"] == "succeeded"
    else:
        assert actual["code"] == row["after"]["status"] and actual["this_call_may_have_sent"] is False
        assert not lab.peers.events("kimi", connection=4)
    assert service.close() == 0


def _reserve(state, key, selection, provider="kimi"):
    return state.admission_store.reserve(ReserveRequest(
        AdmissionKey(provider, "dispatch", key, sha256(key.encode()).hexdigest(), 1),
        "workspace", "project", "PRIVATE prompt", context="PRIVATE context", selection=selection,
    ))


def test_only_selection_evidence_and_disjoint_buckets(default_lab):
    lab = default_lab
    with closing(open_state(lab.root)) as state:
        document = policy_snapshot(state).document
        for key, model in (("old", "old"), ("explicit", "denied"), ("omitted", None), ("ok", "ok")):
            _reserve(state, key, resolve_selection(document, "kimi", model=model))
        _reserve(state, "empty", {})
        _reserve(state, "malformed", {"settings": {"resolved": {}, "sources": 1}})
        snapshot = publish_policy(state, b'schema=1\n[delegation]\ndeny=["kimi/old"]',
                                  expected_revision=read_file(lab.root).revision, source="policy_edit")
        with state.read() as db:
            reads = set()

            def guard(action, table, column, *extra):
                if action == sqlite3.SQLITE_READ and table == "operation":
                    reads.add(column)
                    if column not in {"id", "operation_id", "provider", "kind", "accepted_us", "selection"}:
                        return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            db.set_authorizer(guard)
            report = project_impact(snapshot, db, Combination("kimi", "denied"), {}, 10)
            assert "selection" in reads
            assert report["counts"] == dict(newly_denied=1, newly_unresolved=0, unchanged_allowed=1,
                                            already_blocked=2, unknown=2)
    limited = _impact(lab, "--deny-provider", "kimi", "--limit", "2")
    assert limited["sample"]["truncated"] and limited["sample"]["count"] == limited["counts"]["unknown"] == 2


def test_policy_default_tier_and_changed_permissions(default_lab):
    lab = default_lab
    with closing(open_state(lab.root)) as state:
        policy = policy_snapshot(state).document
        _reserve(state, "implicit", resolve_selection(policy, "codex"), "codex")
        _reserve(state, "explicit", resolve_selection(policy, "codex", permission_request={
            "sandbox": "read-only", "approval_policy": "never",
        }), "codex")
    report = _impact(lab, "--deny-provider", "codex", "--service-tier", "fast")
    assert report["counts"]["newly_unresolved"] == 2
    candidate = lab.directory / "candidate.toml"
    candidate.write_text('schema=1\n[defaults.codex]\nmodel="a/b"\neffort="high"\n'
                         '[delegation]\nallow=[{provider="codex",service_tier="standard"}]\n')
    report = _impact(lab, "--policy-file", candidate)
    explicit, implicit = report["operations"]
    assert explicit["classification"] == "newly_denied"
    assert explicit["after"]["status"] == "permission_not_allowed"
    assert implicit["classification"] == "unchanged_allowed" and implicit["changed"]
    assert implicit["after"]["selected"] == {"model": "a/b", "reasoning_effort": "high",
                                               "service_tier": "standard", "permissions.sandbox": "native",
                                               "permissions.approval_policy": "native"}


def test_missing_field_counts_overlap_without_counting_operations_twice(default_lab):
    lab = default_lab
    with open_state(lab.root) as state:
        omitted = resolve_selection(policy_snapshot(state).document, "codex")
        _reserve(state, "one", omitted, "codex")
        _reserve(state, "invalid-route", {**omitted, "route_id": {"name": "PRIVATE"}}, "codex")
        bad = json.loads(json.dumps(omitted))
        bad["settings"]["resolved"]["permissions.sandbox"] = "PRIVATE"
        _reserve(state, "invalid-permission", bad, "codex")
    flags = ("--deny-provider", "codex", "--model", "fixture", "--effort", "high", "--service-tier", "fast")
    report = _impact(lab, *flags)
    assert report["counts"]["unknown"] == 2
    assert report["counts"]["newly_unresolved"] == 1
    assert report["newly_unresolved_by_field"] == {"model": 1, "reasoning_effort": 1, "service_tier": 1}
    assert sum(report["counts"].values()) == report["sample"]["count"] == 3
    text = lab.cli("policy", "impact", "--state-dir", lab.root, *flags)
    assert text.returncode == 0 and "PRIVATE" not in text.stdout
    assert "model=1  reasoning_effort=1  service_tier=1" in text.stdout


@pytest.mark.parametrize("provider", ["dsh", "agy"])
def test_policy_default_alias_requires_the_original_revision(default_lab, provider):
    lab = default_lab
    data = f'schema=1\n[defaults.{provider}]\nmodel="native-alias"\n'.encode()
    _publish(lab.root, data)
    with open_state(lab.root) as state:
        snapshot = policy_snapshot(state)
        observed = NativeObservation("", combinations=(ModelCombination("canonical", "high", "native-alias"),),
                                     model_names=(("canonical", "native-alias"),))
        selected = resolve_selection(snapshot.document, provider, observation=observed)
        _reserve(state, "aliased", {**selected, "policy_revision": snapshot.revision}, provider)
    flags = ("--deny-provider", provider, "--model", "canonical")
    row, = _impact(lab, *flags)["operations"]
    assert row["classification"] == "newly_denied"
    assert row["before"]["selected"]["model"] == "canonical"
    _publish(lab.root, data.replace(b"native-alias", b"other-model"))
    changed, = _impact(lab, *flags)["operations"]
    assert changed["classification"] == "unchanged_allowed"
    assert changed["before"]["selected"]["model"] == "other-model"


def test_hard_zero_ceiling_matches_mcp_across_roots_and_applies_to_both_preview_sides(default_lab):
    lab = default_lab
    _kimi(lab, 1)
    mcp = lab.serve()
    accepted = mcp.dispatch()
    assert mcp.call("wait", task_id=accepted["task_id"], seconds=5)["business_outcome"] == "succeeded"
    assert mcp.close() == 0
    path = lab.directory / "closed.toml"
    path.write_text("schema=1\n[delegation]\nmax_active=0\n")
    row, = _impact(lab, "--policy-file", path)["operations"]
    assert row["classification"] == "newly_denied" and row["after"]["status"] == "capacity_reached"
    target = lab.directory / "published"
    _publish(target, path.read_bytes())
    mcp = lab.serve(root=target)
    actual = mcp.dispatch()
    assert actual["code"] == row["after"]["status"] and actual["this_call_may_have_sent"] is False
    assert mcp.close() == 0
    assert lab.cli("policy", "override", "add", "concurrency_cap", "kimi", "--max-active", "0",
                   "--duration", "1h", "--apply", "--state-dir", lab.root).returncode == 0
    frozen, = _impact(lab, "--policy-file", lab.root / "policy.toml")["operations"]
    assert frozen["classification"] == "already_blocked"
    assert frozen["before"]["status"] == frozen["after"]["status"] == "capacity_reached"


def test_hot_projection_does_not_mix_a_later_committed_admission(default_lab):
    lab = default_lab
    with open_state(lab.root) as writer:
        selection = resolve_selection(policy_snapshot(writer).document, "kimi", model="a/b")
        _reserve(writer, "earlier", selection)
        assert (lab.root / "store" / "state.sqlite3-wal").stat().st_size > 0

        def project(snapshot, db):
            assert db.execute("PRAGMA query_only").fetchone()[0] == 1
            before = project_impact(snapshot, db, Combination("kimi"), {}, 5)
            _reserve(writer, "later", selection)
            assert project_impact(snapshot, db, Combination("kimi"), {}, 5) == before
            return before["sample"]["count"]

        assert inspect_policy_state(lab.root, project) == 1
        assert _impact(lab, "--deny-provider", "kimi")["sample"]["count"] == 2


def _manifest(root):
    return {p.relative_to(root): (p.stat().st_mtime_ns, sha256(p.read_bytes()).hexdigest()) if p.is_file() else None
            for p in root.rglob("*")}


@pytest.mark.parametrize("hot", [False, True])
def test_read_only_commands_preserve_entire_tree(default_lab, hot):
    lab = default_lab
    with closing(open_state(lab.root)) as state:
        selected = resolve_selection(policy_snapshot(state).document, "kimi", model="a/b")
    database = lab.root / "store/state.sqlite3"
    with (closing(sqlite3.connect(database)) if hot else nullcontext()) as connection:
        with closing(open_state(lab.root)) as state:
            if hot:
                connection.execute("SELECT count(*) FROM operation").fetchone()
            _reserve(state, "latest", selected)
        wal = database.with_name(database.name + "-wal")
        assert (wal.exists() and wal.stat().st_size > 0) == hot
        assert database.with_name(database.name + "-shm").exists() == hot
        before = _manifest(lab.root)
        report = _impact(lab, "--deny-provider", "kimi", "--model", "a/b")
        assert report["counts"]["newly_denied"] == 1
        assert _manifest(lab.root) == before
        proposal = lab.cli("policy", "budget", "dsh", "--max-cost-usd-7d", "4", "--state-dir", lab.root, "--json")
        assert proposal.returncode == 0, proposal.stderr
        assert json.loads(proposal.stdout)["base_revision"] == report["revision"]
        assert _manifest(lab.root) == before
        control = lab.cli("control", "--state-dir", lab.root, "--json")
        assert control.returncode == 0, control.stderr
        result = json.loads(control.stdout)
        assert result["policy"]["revision"] == report["revision"]
        assert result["tasks"][0]["operation_id"] == report["operations"][0]["operation_id"]
        assert "PRIVATE" not in control.stdout
        assert _manifest(lab.root) == before


def test_invalid_candidate_leaves_state_unchanged(default_lab):
    lab = default_lab
    with closing(open_state(lab.root)):
        pass
    before = _manifest(lab.root)
    for args in [("--deny-provider", "kimi", "--service-tier", "fast"),
                 ("--deny-provider", "kimi", "--effort", " "),
                 ("--policy-file", lab.root / "policy.toml", "--model", "a"),
                 ("--deny-provider", "kimi", "--limit", "0")]:
        done = lab.cli("policy", "impact", "--state-dir", lab.root, *args)
        assert done.returncode and "Traceback" not in done.stderr
    assert before == _manifest(lab.root)


def _plan_sample(lab, name, connection):
    if name == "codex":
        steps = completed_steps(text="observed offline")
        final = steps[-1]["send"]["params"]["turn"]["items"][0]
        frames = [*_open_codex(lab), *turn_steps(), *history_steps(lab.workspace, items={TURN_ID: [[final]]}), *steps]
    else:
        session = f"{name}-sample-{connection}"
        frames = [*_open_acp(name, session), *_acp_answer(session, "observed offline")]
    lab.peers.plan(name, [*frames, {"gate": "keep-open"}], connection=connection)


@pytest.mark.parametrize("name", ["agy", "dsh", "codex", "kimi"])
def test_omitted_fields_match_real_admission_for_each_provider(default_lab, name):
    lab = default_lab
    options = ("--codex-binary", BINARIES["codex"], "--codex-home", lab.env["CODEX_HOME"],
               "--agy-binary", BINARIES["agy"])
    request = {"key": "fresh", "instruction": "PRIVATE instruction", "context": "PRIVATE context"}
    _plan_sample(lab, name, 1)
    source = lab.serve(*options, client_name="claude-code")
    original = source.dispatch(name, **request)
    assert original["status"] == "accepted"
    assert source.call("wait", task_id=original["task_id"], seconds=6)["business_outcome"] == "succeeded"
    assert source.close() == 0
    config = (lab.root / "policy.toml").read_bytes()
    field, value = ("service_tier", "fast") if name == "codex" else ("model", "blocked")
    for classification, status in (
        ("newly_denied", "delegation_denied"),
        ("newly_unresolved", "delegation_unresolved"),
        ("unchanged_allowed", "allowed"),
    ):
        target = lab.directory / classification
        rule = f'provider="{name}"'
        args = ["--deny-provider", name]
        if status == "delegation_unresolved":
            rule += f',{field}="{value}"'
            args.extend(("--" + field.replace("_", "-"), value))
        data = config if status == "allowed" else config + f'\n[delegation]\ndeny=[{{{rule}}}]\n'.encode()
        candidate = target.with_suffix(".toml")
        candidate.write_bytes(data)
        decision, = _impact(lab, "--policy-file", candidate)["operations"]
        assert decision["operation_id"] == original["operation_id"]
        assert decision["classification"] == classification and decision["after"]["status"] == status
        if status != "allowed":
            assert decision == _impact(lab, *args)["operations"][0]
        _publish(target, data)
        if status == "allowed":
            _plan_sample(lab, name, 2)
        service = lab.serve(*options, client_name="claude-code", root=target)
        actual = service.dispatch(name, **request)
        if status == "allowed":
            assert actual["status"] == "accepted"
            assert service.call("wait", task_id=actual["task_id"], seconds=6)["business_outcome"] == "succeeded"
        else:
            assert actual["code"] == decision["after"]["status"] and actual["this_call_may_have_sent"] is False
            assert not lab.peers.events(name, connection=2)
        assert service.close() == 0
    method = "turn/start" if name == "codex" else "session/prompt"
    assert [len(lab.peers.received(name, connection=i, method=method)) for i in (1, 2)] == [1, 1]
    assert not lab.peers.events(name, connection=3)


@pytest.mark.parametrize("shape", ["integer", "exponent", "nested"])
def test_extreme_candidate_is_rejected_cleanly_without_modifying_state(default_lab, shape):
    lab = default_lab
    with closing(open_state(lab.root)):
        pass
    before = _manifest(lab.root)
    value = {"integer": "9" * 5000, "exponent": "1e" + "9" * 50, "nested": "[" * 1500 + "]" * 1500}[shape]
    candidate = lab.directory / "candidate.toml"
    data = f"schema=1\n[delegation.budget.dsh]\nmax_cost_usd_24h={value}\n".encode()
    candidate.write_bytes(data)
    done = lab.cli("policy", "impact", "--state-dir", lab.root, "--policy-file", candidate, "--json")
    assert done.returncode == 1 and not done.stdout and "Traceback" not in done.stderr
    assert "chancery:" in done.stderr and value not in done.stderr
    assert _manifest(lab.root) == before
    with pytest.raises(InvalidPolicy):
        parse_policy(data)
