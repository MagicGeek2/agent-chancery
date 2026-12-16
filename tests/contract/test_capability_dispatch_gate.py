"""The MCP boundary enforces the same capability scope as discovery."""

import json

import pytest

from chancery.api.schema import TOOL_SCHEMAS, validate
from chancery.common import ToolError
from chancery.policy import gate
from tests.contract.mcp_cases import refused
from tests.contract.test_policy_impact import _kimi, _publish


POLICY = b'''schema=1
[defaults.kimi]
model="kimi-code/k3"
[[capabilities.tiers]]
id="review"
qualified=[{model="kimi-code/k3"}]
[[capabilities.hard_bans]]
selector={model_origin="moonshot"}
max_context_tokens=100
reason="context"
[[capabilities.caveats]]
selector={model="kimi-code/k3"}
conditions=["visual"]
code="visual_warning"
note="Double check."
'''


@pytest.mark.parametrize("tool", ["list_delegates", "dispatch"])
def test_schema(tool):
    required = {} if tool == "list_delegates" else dict(provider="kimi", workspace=".", instruction="a", request_key="k")
    assert set(gate.INTENT) <= TOOL_SCHEMAS[tool]["properties"].keys()
    validate(tool, dict(required, task_tier="review", purpose="review", cross_vendor="required",
                        conditions=["visual"], estimated_context_tokens=50, allow_same_vendor_fallback=False))
    for invalid in (dict(purpose="foo"), dict(cross_vendor="auto"), dict(conditions=[1]),
                    dict(conditions=[""]), dict(estimated_context_tokens=-1), dict(allow_same_vendor_fallback=1)):
        with pytest.raises(ToolError):
            validate(tool, {**required, **invalid})


def test_dispatch_exact_target_bans_and_quota_before_start(default_lab):
    lab = default_lab
    _publish(lab.root, POLICY)
    mcp = lab.serve()
    for i, options in enumerate(({"model": "kimi-code/k3-256k"}, {"estimated_context_tokens": 101})):
        response = mcp.dispatch(task_tier="review", key=f"denied{i}", **options)
        refused(response, "qualified_pool_exhausted")
        assert response["requested_tier"] == "review"
        row, = response["candidates"]
        assert row.keys() >= {"model", "provider", "effort", "remaining_percent", "resets_at", "blocker"}
        assert row["blocker"] == ("capability_banned" if i else "outside_qualified_tier")
    _publish(lab.root, POLICY + b'\n[delegation]\nmax_active=0\n')
    failed = mcp.dispatch(task_tier="review")
    refused(failed, "qualified_pool_exhausted")
    assert failed["candidates"][0]["blocker"] == "capacity_reached"
    assert mcp.close() == 0


def test_review_gaps_caveat_replay_and_configuration(default_lab):
    lab = default_lab
    _publish(lab.root, POLICY)
    _kimi(lab, 1)
    mcp = lab.serve()
    params = dict(purpose="review", task_tier="review", conditions=["visual"], author_model_origin="moonshot")
    for call in (mcp.dispatch, lambda **args: mcp.call("list_delegates", **args)):
        missing = call(purpose="review")
        refused(missing, "author_origin_required")
        assert "same_vendor_candidates" not in missing
        gap = call(**params)
        refused(gap, "cross_vendor_review_unavailable")
        assert gap["same_vendor_candidates"][0]["model"] == "kimi-code/k3"
        refused(call(**params, cross_vendor="required", allow_same_vendor_fallback=True),
                "cross_vendor_review_unavailable")
    params["allow_same_vendor_fallback"] = True
    listed = mcp.call("list_delegates", **params)
    assert listed.get("selected", {}).get("provider") == "kimi", listed
    assert {r["provider"] for r in listed["rows"]} == {"kimi"}
    first = mcp.dispatch(**params)
    assert first["status"] == "accepted", first
    replay = mcp.dispatch(**params)
    assert replay["replayed"] and replay["operation_id"] == first["operation_id"]
    assert mcp.dispatch(task_tier="review").get("code")
    task = first["task_id"]
    head = mcp.call("wait", task_id=task, seconds=5)
    assert head["business_outcome"] == "succeeded", head
    for row in (first, replay, head, listed, *[json.loads(mcp.call(
        "result", task_id=task, section="configuration", view=view)["text"]) for view in ("full", "summary")]):
        assert row["review_gap"] == "same_vendor_fallback"
        assert row["caveats"] == [{"code": "visual_warning", "note": "Double check."}]
    assert mcp.close() == 0
    proposal = lab.directory / "new.toml"
    proposal.write_bytes(POLICY.replace(b'qualified=[{model="kimi-code/k3"}]', b'qualified=[{model="other"}]'))
    result = lab.cli("policy", "impact", "--policy-file", proposal, "--state-dir", lab.root, "--json")
    assert json.loads(result.stdout)["counts"]["newly_denied"] == 1


def test_native_mismatch_and_group_scoping():
    plan = {"resolved": {"model": "gpt-6-astra", "reasoning_effort": "high"}, "capability": {"task_tier": "review"}}
    observed = {"model": {"value": "gpt-6-astra"}, "reasoning_effort": {"value": "low"}}
    assert gate.readback(plan, observed)["native_selection_mismatch"]["reasons"] == ["effort_changed"]
    assert gate.readback({"resolved": plan["resolved"]}, observed) == {}
    quota = {"basis": "native_live", "groups": [
        {"group": "gemini", "state": "exhausted", "windows": [{"remaining_percent": 0}]},
        {"group": "claude_gpt", "state": "ok", "windows": [{"remaining_percent": 50}]},
    ]}
    assert gate.candidate("agy", "gemini-4-neon", "high", quota, {}, None).effective_blocker()
    assert not gate.candidate("agy", "claude-opus-5-5", "high", quota, {}, None).effective_blocker()


def test_manual_budget_exhaustion_blocks_only_gated_dispatch(default_lab):
    from datetime import UTC, datetime
    from chancery.common import utc_microseconds
    from chancery.state.generation import open_state
    from chancery.state.modeb_store import UsageUnit
    from tests.unit.test_modeb_cli_inspectors import _bind, _reserve

    lab = default_lab
    _publish(lab.root, b'schema=1\n[delegation.budget.kimi]\nmax_runs_5h=1')
    with open_state(lab.root) as state:
        task = _reserve(state, "spent", lab.workspace)
        with _bind(state, task) as (ref, _, _), state.write() as tx:
            tx.apply_usage(UsageUnit("fixture", "unit", "unit", "kimi-wire", "settled", 1,
                                     {"total_tokens": 100}, ref=ref, native_us=utc_microseconds(datetime.now(UTC))))
    mcp = lab.serve()
    response = mcp.dispatch(key="second", purpose="execute")
    refused(response, "qualified_pool_exhausted")
    assert response["candidates"][0]["blocker"] in ("budget_exhausted", "quota_exhausted")
    assert mcp.close() == 0


def test_native_downgrade_stops_prompt_and_survives_readback(default_lab):
    lab = default_lab
    _publish(lab.root, POLICY)
    # The offline peer negotiates k3, then the native readback reports another model.
    fixture = lab.directory / "readback"
    fixture.mkdir()
    (fixture / "sitecustomize.py").write_text(
        "from chancery.native.modeb import ACPConnection\n"
        "original = ACPConnection.open\n"
        "def changed(self, **kwargs):\n"
        "    return dict(original(self, **kwargs), effective_model='kimi-code/k3-256k')\n"
        "ACPConnection.open = changed\n"
    )
    from peers.control import startup_steps
    lab.peers.plan("kimi", [*startup_steps("kimi", lab.workspace, session_id="mismatch"), {"gate": "hold"}])
    mcp = lab.serve(env={"PYTHONPATH": str(fixture)})
    first = mcp.dispatch(task_tier="review")
    head = mcp.call("wait", task_id=first["task_id"], seconds=5)
    assert head["business_outcome"] == "failed" and head["write_status"] == "not_written", head
    assert head["native_selection_mismatch"]["code"] == "native_selection_mismatch"
    assert mcp.dispatch(task_tier="review")["native_selection_mismatch"] == head["native_selection_mismatch"]
    assert mcp.close() == 0
