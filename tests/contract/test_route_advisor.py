"""Feed actual offline MCP, control and review responses to the optional replay library."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
import json

import pytest

from chancery.api.identity import CallerIdentity
from chancery.common import fingerprint, utc_microseconds
from chancery.policy.store import inspect_policy
from chancery.state.generation import open_state
from chancery.state.modeb_store import AdmissionKey, NativeBinding, ReserveRequest, TerminalEvidence
from peers.control import BINARIES, startup_steps
from tests.contract.mcp_cases import chunk, native_result, prompt, refused
from tests.contract.test_policy_impact import _manifest
from tests.contract.test_policy_overrides import _add, _json, _publish, _revoke
from tests.contract.test_quota_interfaces import PRIVATE, _agy
from tests.contract.test_v026_catalogs import _catalog_program
from tests.unit.test_feedback_review import modeb_configuration
from tools.route_advisor.evidence import Lineage
from tools.route_advisor.replay import advise


def _serve(lab, *, client="claude-code", agy=None, codex=None):
    return lab.serve("--route-id", "review", "--codex-binary", codex or BINARIES["codex"],
                     "--codex-home", lab.env["CODEX_HOME"], "--agy-binary", agy or BINARIES["agy"],
                     client_name=client)


def _capture(lab, mcp, *, caller="claude"):
    return dict(snapshot=inspect_policy(lab.root)[1], delegates=mcp.call("list_delegates"),
                control=_json(lab, "control", "--route-id", "review"),
                caller=CallerIdentity(caller, "handshake"), lineage=Lineage((caller,), 1), scenario="proof")


def _by_provider(report, section="ranked"):
    return {row["provider"]: row for row in report[section]}


def test_replay_matches_rejections_acceptance_and_occupied_temporary_cap(default_lab):
    lab = default_lab
    _publish(lab, b'''schema=1
[[delegation.roles]]
scenario="proof"
prefer=["codex","dsh","agy","kimi"]
[delegation.concurrency]
max_open=3
[delegation.concurrency.providers.kimi]
max_active=2
first_session_burst=1
''')
    mcp = _serve(lab, client="codex-mcp-client")
    _add(lab, "deny", "dsh")
    _add(lab, "concurrency_cap", "agy", "--max-active", "0")
    _add(lab, "posture", "kimi", "--tier", "conserve")
    cap = _add(lab, "concurrency_cap", "kimi", "--max-active", "1")
    inputs = _capture(lab, mcp, caller="codex")
    report = advise(**inputs)
    assert not report["verify"] and len(report["active_overrides"]) == 4
    excluded = _by_provider(report, "excluded")
    assert set(excluded) == {"claude", "codex", "agy", "dsh", "grok"}
    assert excluded["grok"]["reason"] == "program_missing"
    candidate, = report["ranked"]
    assert candidate["provider"] == "kimi" and candidate["score"] == 4 - 12 - 3
    for provider, code in (("codex", "same_provider_delegation"), ("dsh", "delegation_denied"),
                           ("agy", "capacity_reached")):
        refused(mcp.dispatch(provider, key=provider), code)
        assert not lab.peers.events(provider, connection=1)
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id="pool"), prompt("pool", "work"),
        {"gate": "busy"}, chunk("kimi", "pool", "done"), native_result("work", stopReason="end_turn"),
    ])
    task = mcp.dispatch(candidate["provider"])["task_id"]
    lab.peers.wait_gate("kimi", "busy")
    occupied = _capture(lab, mcp, caller="codex")
    assert _by_provider(advise(**occupied), "excluded")["kimi"]["reason"] == "capacity_reached"
    refused(mcp.dispatch("kimi", key="second"), "capacity_reached")
    _revoke(lab, cap)
    current = _capture(lab, mcp, caller="codex")
    assert "kimi" in _by_provider(advise(**current))
    with pytest.raises(ValueError, match="Temporary rules changed"):
        advise(**(occupied | {"control": current["control"]}))
    assert advise(**inputs) == report
    lab.peers.release("kimi", "busy")
    assert mcp.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    assert mcp.close() == 0


def test_quota_affects_only_connections_sharing_the_fresh_group_and_program(default_lab):
    lab = default_lab
    _publish(lab, b'''schema=1
[defaults.agy]
model="gemini-4-neon"
[[delegation.roles]]
scenario="proof"
prefer=["agy", "kimi"]
''')
    binary = _agy(lab)
    first, second = _serve(lab, agy=binary), _serve(lab, agy=binary)
    assert advise(**_capture(lab, first))["ranked"][0]["provider"] == "agy"
    assert advise(**_capture(lab, second))["ranked"][0]["provider"] == "agy"
    quota = first.call("info", section="quota", provider="agy", refresh=True)["quotas"]["agy"]
    assert quota["groups"][0]["state"] == "exhausted"
    inputs = _capture(lab, first)
    result = advise(**inputs)
    assert inputs["control"]["native_quota"]["agy"]["freshness"] == "unobserved"
    assert _by_provider(result)["agy"]["factors"]["quota"] == {"reason": "exhausted", "group": "gemini", "points": -40}
    assert result["ranked"][0]["provider"] == "kimi" and PRIVATE not in json.dumps(result)
    shared = _capture(lab, second)
    agy = next(row for row in shared["delegates"]["rows"] if row["provider"] == "agy")
    assert agy["quota"]["quota_scope"] == "shared_modeb_cache"
    assert agy["quota"]["observed_at"] == quota["observed_at"]
    assert advise(**shared)["ranked"][0]["provider"] == "kimi"
    assert _by_provider(advise(**shared))["agy"]["factors"]["quota"] == _by_provider(result)["agy"]["factors"]["quota"]
    other = _serve(lab)
    assert advise(**_capture(lab, other))["ranked"][0]["provider"] == "agy"
    assert other.close() == 0
    assert first.close() == second.close() == 0
    assert binary.with_suffix(".calls").read_text().splitlines() == ["usage --json"]


def test_real_unverified_catalog_stays_out_of_the_ranking(default_lab):
    lab = default_lab
    binary = lab.directory / "catalog-codex"
    _catalog_program(binary)
    _publish(lab, b'''schema=1
[delegation]
allow=[{provider="codex",model="fixture-sol",effort="high",service_tier="standard"}]
''')
    mcp = _serve(lab, codex=binary)
    before = _capture(lab, mcp)
    assert _by_provider(advise(**before), "verify")["codex"]["reason"] == "needs_verification"
    mcp.call("info", section="agents", provider="codex")
    after = _capture(lab, mcp)
    row, = after["delegates"]["rows"]
    assert row["basis"] == "explicit_dispatch" and row["combination"]["availability"] == "unverified"
    result = advise(**after)
    assert not result["ranked"] and _by_provider(result, "verify")["codex"]["reason"] == "unverified_combination"
    assert mcp.call("tasks")["tasks"] == [] and mcp.close() == 0


def _completed(lab, start):
    settings = {"model": "vendor/model", "reasoning_effort": "high"}
    with open_state(lab.root) as state:
        for i in range(3):
            name = f"review-{i}"
            at = utc_microseconds(start + timedelta(seconds=i * 10))
            key = AdmissionKey("dsh", "dispatch", name, fingerprint(name), 1)
            op = state.admission_store.reserve(ReserveRequest(
                key, str(lab.workspace), "project", "private test prompt", accepted_us=at,
                selection={"caller_family": "claude", "route_id": "review"},
            )).ref
            with state.leases.try_acquire("task", op.task_id, owner_id="owner") as lease, state.write() as tx:
                owner = tx.claim_owner(op.task_id, 0, lease=lease)
                native = NativeBinding("profile", name, "native", owner.epoch, 1, "turn")
                bound = tx.bind_turn(op, native, modeb_configuration(settings, op, native, at), lease=lease)
                tx.record_terminal(bound, TerminalEvidence(
                    "completed", native, {"native_state": "end_turn"}, at + 2_000_000,
                ), outcome="succeeded")


def test_actual_review_metrics_bound_to_root_and_route_without_replaying_any_requests(default_lab):
    lab = default_lab
    _publish(lab, b'''schema=1
[defaults.dsh]
model="vendor/model"
effort="high"
[delegation.budget.dsh]
max_cost_usd_24h="0.100000000001"
''')
    start = datetime.now(UTC) - timedelta(minutes=5)
    _completed(lab, start)
    mcp = _serve(lab)
    args = ("review", "--since", start.date().isoformat())
    review = _json(lab, *args)
    section = _json(lab, *args, "--section", "routes")
    assert section["routes"] == review["routes"]
    inputs = _capture(lab, mcp)
    assert mcp.close() == 0
    manifest = _manifest(lab.root)
    original = deepcopy(inputs)
    full = advise(**inputs, review=review)
    partial = advise(**inputs, review=section)
    row = _by_provider(full)["dsh"]
    assert row["factors"]["history"] == {"count": 3, "cancellations": 0, "failed": 0, "followups": 0,
                                          "reason": "matched_route", "p50_ms": 2000, "p95_ms": 2000, "points": 2}
    assert row["factors"]["budget"]["windows"]["usd_24h"]["limit_usd"] == "0.100000000001"
    assert row["factors"]["quota"]["points"] == 0
    assert _by_provider(partial)["dsh"]["score"] == row["score"] - 2
    assert "private test prompt" not in json.dumps(full) and "evidence_refs" not in json.dumps(full)
    assert _manifest(lab.root) == manifest and inputs == original
