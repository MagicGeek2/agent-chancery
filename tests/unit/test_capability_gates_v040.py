"""v0.4.0 capability contracts, including MCP admission against offline peers."""

from copy import deepcopy
import json
import sqlite3
from contextlib import closing
from types import SimpleNamespace

import pytest

from chancery.agents.subject import KNOWN_ORIGINS
from chancery.api.identity import CallerIdentity
from chancery.api.schema import validate
from chancery.common import ToolError
from chancery.policy import gate
from chancery.policy.capabilities import (
    Capabilities, RouteCandidate, SelectionRequest, Selector, evaluate_capability_gate,
    merge_followup_capability_intent, parse_capabilities,
)
from chancery.policy.config import Budget, SameFamily
from tests.contract.test_policy_impact import _publish
from tests.fixtures.delegation import _policy, _server
from test_modeb_provider import _acp_answer, _open_acp
from test_same_family_mcp import _finished, _plan, _running
from test_v027_agy_probe import SESSION, _auth_steps


WIRE = '["deepseek-account","deepseek-flash"]'
POLICY = b'''schema=1
[defaults.kimi]
model="kimi-code/k3.1-pro"
[[capabilities.tiers]]
id="general"
qualified=[{model="kimi-code/k3.1-pro"}, {model="kimi-code/k3-256k"}]
[[capabilities.tiers]]
id="strict"
qualified=[{model="kimi-code/k3.1-pro"}]
note="Large context"
[[capabilities.hard_bans]]
selector={model="kimi-code/k3.1-pro"}
max_context_tokens=900000
reason="Local limit"
[[capabilities.caveats]]
selector={provider="kimi"}
conditions=["visual"]
code="visual"
note="Verify."
'''


@pytest.mark.parametrize("pattern,model", [
    (WIRE, WIRE), (WIRE, "deepseek-flash"), ("deepseek-flash", WIRE), ("deepseek-*", WIRE),
    ("m[12]", "m[12]"), ("m[12]", "m2"),
])
def test_exact_then_glob(pattern, model):
    assert Selector(model=pattern).matches(provider="dsh", model=model, effort=None)


def test_wire_identity_is_canonical_for_tiers_bans_and_readback():
    caps = parse_capabilities({"tiers": [{"id": "fast", "qualified": [{"model": "deepseek-flash"}]}],
                               "hard_bans": [{"selector": {"model": "deepseek-*"}, "reason": "local",
                                              "disallowed_tiers": ["fast"]}]})
    target = gate.candidate("dsh", WIRE, None, {}, {}, None)
    assert target.model_origin == "deepseek" and target.model == WIRE
    outcome = evaluate_capability_gate(caps, [target], SelectionRequest(task_tier="fast"))
    assert outcome.blocked_qualified[0]["ban_reason"] == "local"
    assert gate.readback({"resolved": {"model": WIRE}, "capability": {}}, {"model": "deepseek-flash"}) == {}


@pytest.mark.parametrize("model,limit", [
    ("gpt-6.3-astra", 1_050_000), ("gpt-6-luna", 1_050_000), ("claude-opus-5-5", 1_000_000),
    ("claude-fable-5-2-high", 1_000_000), ("claude-sonnet-5-5-high", 1_000_000), ("gemini-4-neon", 1_000_000), (WIRE, 1_000_000),
    ("deepseek-v4-pro", 1_000_000), ("deepseek-v4.1-flash", 1_000_000),
    ("kimi-code/k3.1-pro-highspeed", 1_048_576), ("k3.1-pro", 1_048_576),
    ("kimi-code/k3-256k", 256_000), ("kimi-k2.5", 256_000),
])
def test_universal_window_boundaries(model, limit):
    candidate = gate.candidate("test", model, None, {}, {}, None)
    assert gate.choose(Capabilities(), [candidate], SelectionRequest(estimated_context_tokens=limit)).selected
    with pytest.raises(ToolError) as exc:
        gate.choose(Capabilities(), [candidate], SelectionRequest(estimated_context_tokens=limit + 1))
    row, = exc.value.details["candidates"]
    assert row["blocker"] == "context_window_exceeded" and row["max_context_tokens"] == limit


def test_readback_checks_native_default_context_window():
    plan = {"resolved": {}, "capability": {"estimated_context_tokens": 256001}}
    observed = {"model": {"value": "kimi-code/k3-256k"}}
    mismatch = gate.readback(plan, observed)["native_selection_mismatch"]
    assert mismatch["code"] == "native_selection_mismatch"
    assert mismatch["reasons"] == ["context_window_exceeded"]
    plan["capability"]["estimated_context_tokens"] = 256000
    assert gate.readback(plan, observed) == {}


@pytest.mark.parametrize("control", [{"ordinary_usage_allowed": False}, {"spend_control_reached": True}])
def test_stale_native_block_keeps_reset_with_healthy_local_budget(control):
    window = {"remaining_percent": 80, "resets_at": 110}
    quota = {"freshness": "stale", "groups": [{"windows": [window]}], **control}
    target = gate.candidate("codex", "gpt-6-luna", None, quota, {"runs_5h": 1}, Budget(max_runs_5h=100), now=100)
    assert target.blocker == "native_block" and target.resets_at == 110
    assert target.remaining_percent is None and target.quota_state == "unknown"
    cost = {"state": "unknown", "accounted_usd": "2", "limit_usd": "10", "unpriced_or_unsettled": 1}
    usage = {"runs_5h": 1, "cost_budget": {"windows": {"24h": cost}}}
    target = gate.candidate("codex", "gpt-6-luna", None, quota, usage, Budget(max_runs_5h=100), now=100)
    assert target.blocker == "native_block" and target.resets_at == 110
    assert target.effective_headroom_percent == 80 and target.quota_state == "unknown"


def test_stale_exhaustion_ends_at_last_zero_reset_across_groups():
    def window(reset, remaining=0):
        return {"remaining_percent": remaining, "resets_at": reset}

    quota = {"freshness": "stale", "groups": [
        {"windows": [window(110), window(150), window(140), window(180, 90)]},
        {"windows": [window(120)]},
    ]}
    target = gate.candidate("kimi", "k3.1-pro", None, quota, {}, None, now=100)
    assert target.blocker == "quota_exhausted" and target.resets_at == 150
    assert gate.candidate("kimi", "k3.1-pro", None, quota, {}, None, now=150).eligible


@pytest.mark.parametrize("state,advice,remaining,flags,reason", [
    ("unknown", "unknown", 0, {}, "quota_exhausted"),
    ("exhausted", None, None, {}, "quota_exhausted"),
    ("ordinary_blocked", None, 80, {}, "native_block"),
    ("unknown", "native_block", 80, {}, "native_block"),
    ("unknown", None, 80, {"ordinary_usage_allowed": False}, "native_block"),
    ("unknown", None, 80, {"spend_control_reached": True}, "native_block"),
])
def test_stale_hard_signals_only_until_reset(state, advice, remaining, flags, reason):
    window = {"remaining_percent": remaining, "resets_at": 110, "pace_ratio": 2, "will_exhaust_before_reset": True}
    quota = {"freshness": "stale", "groups": [{"state": state, "advice": advice, "windows": [window]}], **flags}

    def at(now):
        return gate.candidate("codex", "gpt-6-luna", None, quota, {}, None, now=now)

    assert at(109).blocker == reason and at(109).resets_at == 110
    assert at(109).remaining_percent in (0, None)
    assert not at(110).blocker and not at(111).blocker
    window.pop("resets_at")
    assert not at(109).blocker


def test_stale_positive_windows_never_supply_health_or_extend_a_different_block():
    zero = {"remaining_percent": 0, "resets_at": 100}
    paid = {"remaining_percent": 99, "resets_at": 150, "pace_ratio": 2, "will_exhaust_before_reset": True}
    quota = {"freshness": "stale", "basis": "native_live", "groups": [
        {"group": "gemini", "state": "exhausted", "windows": [zero, paid]},
        {"group": "claude_gpt", "state": "ordinary_blocked", "windows": [paid]},
    ]}
    gemini = gate.candidate("agy", "gemini-4-neon", None, quota, {}, None, now=100)
    assert gemini.eligible and gemini.quota_state == "unknown"
    assert gemini.remaining_percent is gemini.pacing_ratio is None and not gemini.exhausts_before_reset
    assert gate.candidate("agy", "claude-opus-5-5", None, quota, {}, None, now=100).blocker == "native_block"


def test_unified_budget_headroom_ranking_across_billing_models():
    candidates = [
        RouteCandidate("payg_unbudgeted", "test", billing_model="payg", unbudgeted_payg=True, quota_state="healthy"),
        RouteCandidate("payg_healthy", "test", billing_model="payg", quota_state="healthy", remaining_percent=95),
        RouteCandidate("sub_unknown", "test", billing_model="subscription", quota_state="unknown"),
        RouteCandidate("sub_healthy_low", "test", billing_model="subscription", quota_state="healthy", remaining_percent=60),
        RouteCandidate("sub_healthy_high", "test", billing_model="subscription", quota_state="healthy", remaining_percent=90),
    ]
    for risk in ("caution", "critical"):
        candidates.append(RouteCandidate(risk, "test", billing_model="subscription", quota_state=risk))
    candidates.append(RouteCandidate("exhausting", "test", billing_model="subscription", exhausts_before_reset=True))
    ranked = gate.choose(Capabilities(), candidates, SelectionRequest()).ranked_qualified
    assert [item.provider for item in ranked] == [
        "payg_healthy", "sub_healthy_high", "sub_healthy_low", "sub_unknown", "caution", "critical", "exhausting",
        "payg_unbudgeted",
    ]


def test_review_excludes_only_the_author_and_unconfirmed_origins():
    targets = [RouteCandidate("agy", "gemini-4-neon", model_origin="google"),
               RouteCandidate("agy", "claude-opus-5-5", model_origin="anthropic"),
               RouteCandidate("codex", "unknown", model_origin="openai", model_origin_confirmed=False)]
    request = SelectionRequest(purpose="review", author_model_origin="google")
    outcome = gate.choose(Capabilities(), targets, request)
    assert outcome.ranked_qualified == (targets[1],)
    assert outcome.blocked_qualified[0]["blocker"] == "model_origin_unconfirmed"
    blocked = evaluate_capability_gate(Capabilities(), targets[::2], request)
    assert blocked.same_vendor_candidates == (targets[0].summary_dict(),)
    unknown = evaluate_capability_gate(Capabilities(), targets, SelectionRequest(purpose="review"))
    assert unknown.error_code == "author_origin_required" and not unknown.same_vendor_candidates
    waived = SelectionRequest(purpose="review", cross_vendor="none", allow_same_vendor_fallback=True)
    assert gate.choose(Capabilities(), targets, waived).review_gap == "same_vendor_fallback"


@pytest.mark.parametrize("alias", ["gemini", "claude", "codex", "agy"])
def test_declarations_require_vendor_names(alias):
    caller = CallerIdentity("agy", "handshake")
    for field in ("author_model_origin", "caller_model_origin"):
        with pytest.raises(ToolError) as exc:
            if field == "author_model_origin":
                gate.request_for(None, caller, {"purpose": "review", field: alias})
            else:
                caller.with_origin(alias)
        assert exc.value.code == "invalid_params" and exc.value.details["field"] == field
        assert all(origin in str(exc.value) for origin in KNOWN_ORIGINS)


def test_origin_precedence_unconfirmed_and_nested_caller():
    tasks = SimpleNamespace(delegation_context=SimpleNamespace(depth=1, nested_delegation="allow"),
                            confirmed_parent_origin=lambda *_: "google", reviewed_task_origin=lambda _: None)
    caller = CallerIdentity("agy", "handshake").with_origin("openai")
    args = {"purpose": "review"}
    assert gate.request_for(tasks, caller, args).author_model_origin == "google"
    assert gate.request_for(tasks, caller, dict(args, author_model_origin="openai")).author_model_origin == "openai"
    with pytest.raises(ToolError) as exc:
        gate.request_for(tasks, caller, dict(args, reviewed_task_id="unknown"))
    assert exc.value.code == "author_origin_unconfirmed"
    assert caller.check_delegation("agy", rule=SameFamily(("agy",), 2, True), context=tasks.delegation_context,
                                   parent_origin=tasks.confirmed_parent_origin) == "google"
    with pytest.raises(ToolError):
        caller.with_origin("invalid vendor")


def _tiers():
    return parse_capabilities({"tiers": [
        {"id": "general", "qualified": [{"model": "m"}, {"model": "n"}]},
        {"id": "strict", "qualified": [{"model": "m", "effort": "high"}]},
        {"id": "other", "qualified": [{"model": "z"}]},
        {"id": "mixed", "qualified": [{"model": "m", "effort": "high"}, {"model": "z"}]},
    ]})


STRICT = dict(purpose="review", task_tier="strict", cross_vendor="required", allow_same_vendor_fallback=False,
              conditions=["a", "b"], estimated_context_tokens=200, reviewed_task_id="t", author_model_origin="openai")


def test_merged_intent_survives_multiple_turns_without_stale_decision_fields():
    first = dict(purpose="execute", cross_vendor="none", conditions=["a"], estimated_context_tokens=100,
                 allow_same_vendor_fallback=True, review_gap="old", caveats=[{}])
    second = merge_followup_capability_intent(first, {"task_tier": "general", "cross_vendor": "prefer"}, _tiers())
    third = merge_followup_capability_intent(second, STRICT, _tiers())
    assert third == STRICT == merge_followup_capability_intent(third, {}, _tiers())


@pytest.mark.parametrize("override", [
    {"purpose": "execute"}, {"cross_vendor": "prefer"}, {"allow_same_vendor_fallback": True},
    {"estimated_context_tokens": 199}, {"conditions": ["b"]}, {"task_tier": "general"},
    {"task_tier": "other"}, {"task_tier": "mixed"}, {"author_model_origin": "google"}, {"reviewed_task_id": "u"},
])
def test_contract_cannot_be_relaxed(override):
    with pytest.raises(ToolError) as exc:
        merge_followup_capability_intent(STRICT, override, _tiers())
    assert exc.value.code == "capability_contract_downgrade"


@pytest.mark.parametrize("tool,required", [
    ("dispatch", dict(instruction="work", request_key="k", workspace=".", provider="kimi")),
    ("followup", dict(instruction="work", request_key="k", task_id="t")), ("list_delegates", {}),
])
def test_schema(tool, required):
    validate(tool, dict(required, **STRICT, caller_model_origin="google"))
    for key, size in (("reviewed_task_id", 128), ("author_model_origin", 64), ("caller_model_origin", 64)):
        with pytest.raises(ToolError):
            validate(tool, {**required, key: "a" * (size + 1)})


def _contracts(lab):
    with closing(sqlite3.connect(f"file:{lab.root / 'store/state.sqlite3'}?mode=ro", uri=True)) as db:
        return [json.loads(row[0])["settings"]["capability"]
                for row in db.execute("SELECT selection FROM operation ORDER BY id")]


def test_mcp_review_origin_and_policy_summary(default_lab):
    lab = default_lab
    _publish(lab.root, POLICY)
    lab.peers.plan("kimi", [*_open_acp("kimi", "author", model="kimi-code/k3.1-pro"), *_acp_answer("author", "one")])
    mcp = lab.serve()
    summary = mcp.call("info", section="policy", view="summary")
    assert "roles" not in summary["delegation"]
    catalog = summary["capabilities"]
    assert "note" not in catalog["tiers"][0]
    assert catalog["tiers"][1] == {"id": "strict", "qualified": ["kimi-code/k3.1-pro"], "note": "Large context"}
    assert catalog["hard_bans_count"] == catalog["caveats_count"] == 1
    assert catalog["hard_bans"][0]["reason"] == "Local limit"
    assert "roles" in mcp.call("info", section="policy", view="full")["delegation"]
    for call in (mcp.dispatch, lambda **args: mcp.call("list_delegates", **args)):
        missing = call(purpose="review")
        assert missing["code"] == "author_origin_required" and "same_vendor_candidates" not in missing
        assert call(purpose="review", reviewed_task_id="missing")["code"] == "reviewed_task_not_found"
        assert call(purpose="review", author_model_origin="bad vendor")["code"] == "invalid_params"
    author = mcp.dispatch(key="author", task_tier="strict")
    assert mcp.call("wait", task_id=author["task_id"], seconds=5)["business_outcome"] == "succeeded"
    review = dict(task_tier="strict", purpose="review", reviewed_task_id=author["task_id"])
    for call in (mcp.dispatch, lambda **args: mcp.call("list_delegates", **args)):
        conflict = call(**review, author_model_origin="google")
        assert conflict["code"] == "invalid_params" and conflict["reason"] == "author_origin_conflict"
        same = call(**review)
        assert same["code"] == "cross_vendor_review_unavailable"
        assert same["same_vendor_candidates"][0]["model_origin"] == "moonshot"
    listed = mcp.call("list_delegates", purpose="review", author_model_origin="openai", task_tier="strict")
    assert listed["selected"]["provider"] == "kimi"
    assert len(_contracts(lab)) == 1
    assert mcp.close() == 0


@pytest.mark.parametrize("options", [{}, {"cross_vendor": "none"}])
def test_mcp_execute_can_set_review_options_on_upgrade(default_lab, options):
    lab = default_lab
    _publish(lab.root, POLICY)
    for turn in (1, 2):
        lab.peers.plan("kimi", [*_open_acp("kimi", "upgrade", model="kimi-code/k3.1-pro", followup=turn > 1),
                                *_acp_answer("upgrade", "ok")], connection=turn)
    mcp = lab.serve()
    task = mcp.dispatch(task_tier="general")["task_id"]
    assert mcp.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    receipt = mcp.call("followup", task_id=task, request_key="upgrade", instruction="review", purpose="review",
                       author_model_origin="moonshot", allow_same_vendor_fallback=True, **options)
    assert receipt.get("review_gap") == "same_vendor_fallback", receipt
    assert mcp.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    first, second = _contracts(lab)
    assert not first["allow_same_vendor_fallback"] and second["allow_same_vendor_fallback"]
    assert first["cross_vendor"] == "prefer" and second["cross_vendor"] == options.get("cross_vendor", "prefer")
    assert second["purpose"] == "review" and second["task_tier"] == "general"
    assert mcp.close() == 0


@pytest.mark.parametrize("rule,blocker", [
    (b'deny=[{provider="kimi",model="kimi-code/k3.1-pro"}]', "delegation_denied"),
    (b"max_active=0", "capacity_reached"),
])
def test_gated_followup_denials_report_inherited_tier_and_candidate(default_lab, rule, blocker):
    lab = default_lab
    _publish(lab.root, POLICY)
    lab.peers.plan("kimi", [*_open_acp("kimi", "work", model="kimi-code/k3.1-pro"), *_acp_answer("work", "ok")])
    mcp = lab.serve()
    task = mcp.dispatch(task_tier="general")["task_id"]
    assert mcp.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    _publish(lab.root, POLICY + b"\n[delegation]\n" + rule)
    failure = mcp.call("followup", task_id=task, request_key="blocked", instruction="continue")
    assert failure["code"] == "qualified_pool_exhausted" and failure["requested_tier"] == "general", failure
    row, = failure["candidates"]
    assert row["blocker"] == blocker and row["model"] == "kimi-code/k3.1-pro" and row["provider"] == "kimi"
    assert not failure["this_call_may_have_sent"] and len(_contracts(lab)) == 1
    assert not lab.peers.events("kimi", connection=2)
    assert mcp.close() == 0


def test_mcp_followup_rechecks_and_persists_every_turn(default_lab):
    lab = default_lab
    _publish(lab.root, POLICY)
    for turn in (1, 2, 3):
        lab.peers.plan("kimi", [*_open_acp("kimi", "work", model="kimi-code/k3.1-pro", followup=turn > 1),
                                *_acp_answer("work", "ok")], connection=turn)
    mcp = lab.serve()
    initial = dict(task_tier="general", purpose="execute", estimated_context_tokens=300000, conditions=["text"])
    task = mcp.dispatch(**initial)["task_id"]

    def wait():
        head = mcp.call("wait", task_id=task, seconds=5)
        assert head["business_outcome"] == "succeeded", head

    def follow(key, **kwargs):
        return mcp.call("followup", task_id=task, instruction="continue", request_key=key, **kwargs)

    wait()
    assert follow("small", model="kimi-code/k3-256k")["candidates"][0]["blocker"] == "context_window_exceeded"
    assert follow("banned", estimated_context_tokens=900001)["candidates"][0]["blocker"] == "capability_banned"
    assert follow("unknown", purpose="review")["code"] == "author_origin_required"
    assert follow("same", purpose="review", author_model_origin="moonshot")["code"] == "cross_vendor_review_unavailable"
    assert follow("self", purpose="review", reviewed_task_id=task)["code"] == "review_isolation_unavailable"
    assert len(_contracts(lab)) == 1 and not lab.peers.events("kimi", connection=2)
    tighter = dict(purpose="review", author_model_origin="google", task_tier="strict",
                   cross_vendor="required", conditions=["text", "visual"])
    receipt = follow("second", **tighter)
    assert receipt["status"] == "accepted", receipt
    wait()
    assert follow("second", **tighter)["replayed"]
    assert follow("second", purpose="execute")["code"] == "request_key_conflict"
    assert follow("downgrade", purpose="execute")["code"] == "capability_contract_downgrade"
    assert follow("off-tier", model="kimi-code/k3-256k")["candidates"][0]["blocker"] == "outside_qualified_tier"
    assert follow("third")["caveats"][0]["code"] == "visual"
    wait()
    first, second, third = _contracts(lab)
    assert first == SelectionRequest(**initial).intent()
    assert second == third == {**first, **tighter, "caveats": [{"code": "visual", "note": "Verify."}]}
    _publish(lab.root, POLICY.replace(b"900000", b"100000"))
    assert follow("new-ban")["candidates"][0]["blocker"] == "capability_banned"
    assert len(_contracts(lab)) == 3
    assert mcp.close() == 0


def test_top_level_same_family_declaration_survives_native_confirmation(default_lab):
    lab = default_lab
    _policy(lab, ["agy"], strict=True)
    menu = deepcopy(SESSION)
    menu["models"]["availableModels"].append({"modelId": "claude-opus-5-5-high", "name": "Claude Opus 5.5 (High)"})
    menu["configOptions"][0]["options"].append({"value": "claude-opus-5-5", "name": "Claude Opus 5.5"})
    listing = "\n".join(row["modelId"] + "\t" + row["name"] for row in menu["models"]["availableModels"])
    lab.peers.plan("agy", _auth_steps({"result": menu}, closes=True))
    _plan(lab, "agy", connection=2)
    probe = _server(lab, "kimi", env={"TEST_AGY_MENU": listing})
    assert "catalogs" in probe.call("info", section="agents", provider="agy")
    assert probe.close() == 0
    owner = _server(lab, "agy", env={"TEST_AGY_MENU": listing})
    listed = owner.call("list_delegates", caller_model_origin="google", requested_name="agy")
    assert any(row["provider"] == "agy" for row in listed["rows"]), listed
    assert owner.dispatch("agy", model="gemini-4-neon", caller_model_origin="google")["code"] == "same_model_origin"
    task = _running(lab, owner, "agy", connection=2, model="claude-opus-5-5", reasoning_effort="high",
                    caller_model_origin="google")
    _finished(lab, owner, "agy", task, connection=2)
    assert owner.dispatch("agy", key="missing")["code"] == "model_origin_unconfirmed"
    assert owner.close() == 0


@pytest.mark.parametrize("budget", [False, True])
def test_mcp_stale_quota_stops_followup_even_with_local_budget(default_lab, budget):
    from datetime import UTC, datetime, timedelta

    from chancery.agents import quota_cache
    from chancery.agents.quota import Group, NATIVE_SOURCES, QuotaSnapshot, Window
    from chancery.agents.quota_service import QuotaService
    from chancery.agents.routes import resolve_routes
    from chancery.policy.selection import RouteBinding
    from chancery.policy.store import modeb_policy_lock
    from chancery.state.generation import open_state
    from peers.control import BINARIES

    lab = default_lab
    _publish(lab.root, POLICY + (b"\n[delegation.budget.kimi]\nmax_runs_5h=100\n" if budget else b""))
    lab.peers.plan("kimi", [*_open_acp("kimi", "native", model="kimi-code/k3.1-pro"), *_acp_answer("native", "ok")])
    mcp = lab.serve()
    task = mcp.dispatch(task_tier="strict")["task_id"]
    assert mcp.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    routes = resolve_routes({"kimi_binary": str(BINARIES["kimi"])}, env=lab.env, cwd=lab.cwd)
    service = QuotaService(routes, RouteBinding(), env=lab.env, cwd=lab.cwd)
    now = datetime.now(UTC)
    reset = int(now.timestamp()) + 3600
    group = Group("default", (Window("5h", 300, 0, reset, "rolling"),), True)
    snapshot = QuotaSnapshot(NATIVE_SOURCES["kimi"], (now - timedelta(seconds=350)).isoformat(), (group,))
    with open_state(lab.root) as state, modeb_policy_lock(state):
        quota_cache.merge(state, service.route_key("kimi"), snapshot)
    service.stop()
    for response in (mcp.call("list_delegates", task_tier="strict"), mcp.dispatch(key="blocked", task_tier="strict"),
                     mcp.call("followup", task_id=task, request_key="next", instruction="continue")):
        assert response.get("code") == "qualified_pool_exhausted", response
        row = response["candidates"][0]
        assert row["blocker"] == "quota_exhausted" and row["resets_at"] == reset
    assert len(_contracts(lab)) == 1 and not lab.peers.events("kimi", connection=2)
    assert mcp.close() == 0


def test_mcp_explicit_author_replay_gap_and_caveats(default_lab):
    lab = default_lab
    _publish(lab.root, POLICY)
    lab.peers.plan("kimi", [*_open_acp("kimi", "review", model="kimi-code/k3.1-pro"), *_acp_answer("review", "ok")])
    mcp = lab.serve()
    args = dict(purpose="review", author_model_origin="moonshot", task_tier="strict", conditions=["visual"],
                allow_same_vendor_fallback=True)
    assert mcp.dispatch(**args, cross_vendor="required")["code"] == "cross_vendor_review_unavailable"
    listed = mcp.call("list_delegates", **args)
    receipt = mcp.dispatch(**args)
    task = receipt["task_id"]
    replay = mcp.dispatch(**args)
    assert replay["replayed"] and replay["operation_id"] == receipt["operation_id"]
    head = mcp.call("wait", task_id=task, seconds=5)
    assert head["business_outcome"] == "succeeded"
    for row in (listed, receipt, replay, head, *[json.loads(mcp.call(
            "result", task_id=task, section="configuration", view=view)["text"]) for view in ("full", "summary")]):
        assert row["review_gap"] == "same_vendor_fallback" and row["caveats"][0]["code"] == "visual"
    assert mcp.close() == 0


def test_unconfirmed_author_never_inferred_from_provider(default_lab):
    from chancery.state.generation import open_state
    from tests.unit.test_modeb_cli_inspectors import _reserve

    lab = default_lab
    _publish(lab.root, POLICY)
    with open_state(lab.root) as state:
        ref = _reserve(state, "unconfirmed", lab.workspace)
    mcp = lab.serve()
    review = dict(purpose="review", reviewed_task_id=ref.task_id, task_tier="strict")
    for call in (mcp.dispatch, lambda **args: mcp.call("list_delegates", **args)):
        failure = call(**review)
        assert failure["code"] == "author_origin_unconfirmed" and "author_model_origin" in failure["message"]
    listed = mcp.call("list_delegates", **review, author_model_origin="google")
    assert listed["selected"]["model_origin"] == "moonshot"
    assert mcp.close() == 0


def test_mcp_unbudgeted_payg_falls_behind_subscription_and_summary_preserves_effort(default_lab):
    lab = default_lab
    _publish(lab.root, POLICY + b'''
[defaults.dsh]
model="deepseek-v4-pro"
effort="high"
[[capabilities.tiers]]
id="both"
qualified=[{model="deepseek-v4-pro", effort="high"}, {model="kimi-code/k3.1-pro"}]
''')
    mcp = lab.serve()
    report = mcp.call("info", section="policy", view="summary")
    assert report["capabilities"]["tiers"][-1]["qualified"][0] == "deepseek-v4-pro [high]"
    listed = mcp.call("list_delegates", task_tier="both")
    assert [r["provider"] for r in listed["rows"]] == ["kimi", "dsh"], listed
    assert mcp.close() == 0


def test_mcp_budgeted_payg_competes_with_subscription_by_remaining_headroom(default_lab):
    lab = default_lab
    _publish(lab.root, POLICY + b'''
[defaults.dsh]
model="deepseek-v4-pro"
effort="high"
[delegation.budget.dsh]
max_cost_cny_7d=50
[[capabilities.tiers]]
id="both"
qualified=[{model="kimi-code/k3.1-pro"}, {model="deepseek-v4-pro", effort="high"}]
''')
    mcp = lab.serve()
    listed = mcp.call("list_delegates", task_tier="both")
    assert [r["provider"] for r in listed["rows"]] == ["dsh", "kimi"], listed
    assert mcp.close() == 0


def test_rolling_5h_window_does_not_mask_scheduled_7d_ahead_warning():
    from chancery.agents.quota import Group, QuotaSnapshot, Window, public_groups

    now = 1_797_350_000
    snapshot = QuotaSnapshot(
        "kimi_oauth_usage",
        "2026-12-15T14:38:37Z",
        (Group("default", (
            Window("5h", 300, 100.0, now + 17_479, "rolling"),
            Window("7d", 10080, 39.3, now + 417_079, "scheduled"),
        ), True),),
    )
    [group] = public_groups(snapshot, now, stale=False)
    assert group["state"] == "ok"
    assert group["advice"] == "ahead"

    candidate = gate.candidate(
        "kimi", "kimi-code/k3.1-pro-highspeed", "high",
        {"basis": "native_live", "freshness": "fresh", "groups": [group]},
        {}, None, now=now,
    )
    assert candidate.quota_state == "caution"
    assert candidate.remaining_percent == 39.3


def test_capability_gate_and_readback_unify_dsh_and_kimi_wire_ids():
    from chancery.policy.capabilities import verify_native_selection

    catalog = parse_capabilities({
        "tiers": [{"id": "work", "qualified": [{"model": "deepseek-flash", "effort": "high"},
                                               {"model": "k3.1-pro-highspeed", "effort": "high"}]}],
        "hard_bans": [{"selector": {"model": "deepseek-flash"}, "max_context_tokens": 1000, "reason": "ctx cap"}],
    })
    dsh_wire = '["deepseek-account","deepseek-flash"]'
    kimi_wire = "kimi-code/k3.1-pro-highspeed"
    banned = evaluate_capability_gate(
        catalog,
        [RouteCandidate("dsh", dsh_wire, "high", model_origin="deepseek", max_context_tokens=1_000_000)],
        SelectionRequest(task_tier="work", estimated_context_tokens=1001),
    )
    assert banned.status == "blocked" and banned.error_code == "capability_banned"
    assert gate.candidate_origin(dsh_wire) == "deepseek"
    assert gate.candidate_origin(kimi_wire) == "moonshot"
    assert gate._candidate_context_window(dsh_wire) == 1_000_000
    assert gate._candidate_context_window(kimi_wire) == 1_048_576
    assert verify_native_selection(
        requested_model="deepseek-flash", requested_effort="high",
        observed_model=dsh_wire, observed_effort="high",
        provider="dsh", model_origin="deepseek", capabilities=catalog, task_tier="work",
    ) is None
    assert verify_native_selection(
        requested_model="k3.1-pro-highspeed", requested_effort="high",
        observed_model=kimi_wire, observed_effort="high",
        provider="kimi", model_origin="moonshot", capabilities=catalog, task_tier="work",
    ) is None
    # Missing observed values MUST report *_unverified rather than falsely claiming *_changed!
    unverified = verify_native_selection(
        requested_model="k3.1-pro-highspeed", requested_effort="high",
        observed_model=kimi_wire, observed_effort=None,
        provider="kimi", model_origin="moonshot",
    )
    assert unverified is not None and unverified["reasons"] == ["effort_unverified"]
    assert "observed_effort" not in unverified


def test_readback_avoids_false_effort_mismatch_when_step_logs_omit_effort_and_catches_real_drift():
    plan_kimi = {
        "resolved": {"model": "k3.2-flash", "reasoning_effort": "high"},
        "capability": {"task_tier": "long_context_synthesis"},
    }
    # 1) Kimi multi-step: wire.jsonl modelSteps omits thinkingEffort, while acp_config_readback confirmed high.
    eff_kimi = {
        "model": {"value": "kimi-code/k3.2-flash", "level": "server_reported", "source": "acp_config_readback"},
        "reasoning_effort": {"value": "high", "level": "server_reported", "source": "acp_config_readback"},
        "fields": {
            "model": {"value": "k3.2-flash", "level": "native_turn_config"},
            "reasoning_effort": {"value": None, "level": "unknown", "reason": "native_step_settings_differ_or_missing"},
        },
        "steps": [
            {"step_ref": "1:a", "fields": {"model": {"value": "k3.2-flash"}, "reasoning_effort": {"value": None, "level": "unknown"}}},
            {"step_ref": "2:b", "fields": {"model": {"value": "k3.2-flash"}, "reasoning_effort": {"value": None, "level": "unknown"}}},
        ],
    }
    assert gate.readback(plan_kimi, eff_kimi, provider="kimi") == {}

    # 2) DSH multi-step: step 1 logged request/header reasoningEffort=high, steps 2..N omitted it.
    plan_dsh = {
        "resolved": {"model": '["deepseek-account","deepseek-flash"]', "reasoning_effort": "high"},
        "capability": {"task_tier": "routine_review"},
    }
    eff_dsh = {
        "model": {"value": '["deepseek-account","deepseek-flash"]', "level": "server_reported", "source": "acp_config_readback"},
        "reasoning_effort": {"value": "high", "level": "server_reported", "source": "acp_config_readback"},
        "fields": {
            "model": {"value": "deepseek-flash", "level": "native_turn_config"},
            "reasoning_effort": {"value": None, "level": "unknown", "reason": "native_step_settings_differ_or_missing"},
        },
        "steps": [
            {"step_ref": "1:10", "fields": {"model": {"value": "deepseek-flash"}, "reasoning_effort": {"value": "high", "level": "native_turn_config"}}},
            {"step_ref": "2:20", "fields": {"model": {"value": "deepseek-flash"}, "reasoning_effort": {"value": None, "level": "unknown"}}},
        ],
    }
    assert gate.readback(plan_dsh, eff_dsh, provider="dsh") == {}

    # 3) Real mid-turn step change (one step ran on k3.1-pro) MUST still surface model_changed WITH observed_model!
    eff_kimi_drift = deepcopy(eff_kimi)
    eff_kimi_drift["fields"]["model"] = {"value": None, "level": "unknown", "reason": "native_step_settings_differ_or_missing"}
    eff_kimi_drift["steps"][1]["fields"]["model"] = {"value": "k3.1-pro", "level": "native_turn_config"}
    drift = gate.readback(plan_kimi, eff_kimi_drift, provider="kimi")["native_selection_mismatch"]
    assert drift["reasons"] == ["model_changed"]
    assert drift["observed_model"] == "k3.1-pro"
    assert drift["observed_effort"] == "high"

    # 4) Real mid-turn DSH effort downgrade (step 2 dropped to low) MUST surface effort_changed WITH observed_effort="low"!
    eff_dsh_drop = deepcopy(eff_dsh)
    eff_dsh_drop["steps"][1]["fields"]["reasoning_effort"] = {"value": "low", "level": "native_turn_config"}
    drop = gate.readback(plan_dsh, eff_dsh_drop, provider="dsh")["native_selection_mismatch"]
    assert drop["reasons"] == ["effort_changed"]
    assert drop["observed_effort"] == "low"

    # 5) Omitted-step / reply_model conflict (every visible step populated yet fields.model is unknown) MUST NOT mask!
    eff_omitted = deepcopy(eff_kimi)
    eff_omitted["fields"]["model"] = {"value": None, "level": "unknown", "reason": "native_step_settings_differ_or_missing"}
    eff_omitted["steps_omitted"] = 2
    omitted = gate.readback(plan_kimi, eff_omitted, provider="kimi")["native_selection_mismatch"]
    assert omitted["reasons"] == ["model_unverified"]

    # 6) Codex mid-turn effort drift without `fields` subdict surfaces concrete disagreeing step value!
    plan_codex = {"resolved": {"model": "gpt-6.3-astra", "reasoning_effort": "xhigh"}, "capability": {"task_tier": "t2"}}
    eff_codex_drift = {
        "model": {"value": "gpt-6.3-astra", "level": "native_turn_config"},
        "reasoning_effort": {"value": None, "level": "unknown", "reason": "native_turn_configuration_varies"},
        "steps": [
            {"step_ref": "rollout:10", "fields": {"model": {"value": "gpt-6.3-astra"}, "reasoning_effort": {"value": "xhigh"}}},
            {"step_ref": "rollout:20", "fields": {"model": {"value": "gpt-6.3-astra"}, "reasoning_effort": {"value": "medium"}}},
        ],
    }
    cdrift = gate.readback(plan_codex, eff_codex_drift, provider="codex")["native_selection_mismatch"]
    assert cdrift["reasons"] == ["effort_changed"]
    assert cdrift["observed_effort"] == "medium"

    # 7) Codex model_reroute_conflict MUST NOT be masked by a matching rollout step!
    eff_codex_reroute = {
        "model": {"value": None, "level": "unknown", "reason": "model_reroute_conflict"},
        "reasoning_effort": {"value": "xhigh", "level": "native_turn_config"},
        "steps": [
            {"step_ref": "rollout:10", "fields": {"model": {"value": "gpt-6.3-astra"}, "reasoning_effort": {"value": "xhigh"}}},
        ],
    }
    rr = gate.readback(plan_codex, eff_codex_reroute, provider="codex")["native_selection_mismatch"]
    assert rr["reasons"] == ["model_unverified"]

    # 8) Disagreeing server_reported acp_config_readback MUST NOT be masked by a matching step 1!
    eff_dsh_top_low = deepcopy(eff_dsh)
    eff_dsh_top_low["reasoning_effort"] = {"value": "low", "level": "server_reported", "source": "acp_config_readback"}
    top_low = gate.readback(plan_dsh, eff_dsh_top_low, provider="dsh")["native_selection_mismatch"]
    assert top_low["reasons"] == ["effort_changed"]
    assert top_low["observed_effort"] == "low"

    # 9) Partial-step unknown fields.model MUST NOT be masked by startup acp_config_readback!
    eff_partial_model = deepcopy(eff_kimi)
    eff_partial_model["fields"]["model"] = {"value": None, "level": "unknown", "reason": "native_step_settings_differ_or_missing"}
    eff_partial_model["steps"][1]["fields"]["model"] = {"value": None, "level": "unknown"}
    pm = gate.readback(plan_kimi, eff_partial_model, provider="kimi")["native_selection_mismatch"]
    assert pm["reasons"] == ["model_unverified"]


def test_mcp_info_guide_and_calls_include_probes_wired(default_lab):
    mcp = default_lab.serve()
    guide = mcp.call("info", section="guide")
    assert guide["read_only"] is True and guide["workflow"] and "dispatch" in guide and "close" in guide
    without_probes = mcp.call("info", section="calls", include_probes=False)
    with_probes = mcp.call("info", section="calls", include_probes=True)
    assert "records" in without_probes and "records" in with_probes
    assert mcp.close() == 0


@pytest.mark.parametrize("suffix", ["-low", "-medium", "-high", "-xhigh"])
@pytest.mark.parametrize("group", ['', 'quota_group = "gemini"'])
def test_implicit_agy_context_in_candidate_and_projected_evidence(tmp_path, suffix, group):
    from chancery.agents.models import context_window_tokens, model_origin
    from chancery.state.modeb_projection import _configuration_gate

    path = tmp_path / "model-catalog.toml"
    path.write_text(f"""schema = "agent-chancery-model-catalog/v1"
[models.gemini-5-future]
origin = "google"
{group}
context_window_tokens = 123456
""")
    model = "gemini-5-future" + suffix
    assert context_window_tokens(model, "agy", override_path=path) == 123456
    assert context_window_tokens(model, "codex", override_path=path) is None
    candidate = gate.candidate("agy", model, None, {}, {}, None, override_path=path)
    assert candidate.max_context_tokens == 123456
    assert model_origin(model, "agy", override_path=path) == candidate.model_origin == "google"
    caps = parse_capabilities({
        "tiers": [{"id": "work", "qualified": [{"model": model}]}],
        "hard_bans": [{"selector": {"model_origin": "google"}, "reason": "local", "disallowed_tiers": ["work"]}],
    })
    outcome = evaluate_capability_gate(caps, [candidate], SelectionRequest(task_tier="work"))
    assert outcome.blocked_qualified[0]["ban_reason"] == "local"
    plan = {"resolved": {}, "capability": {"estimated_context_tokens": 123457}}
    actual = {"model": {"value": model}}
    row = {"provider": "agy", "facts": "{}"}
    evidence = _configuration_gate(row, plan, {"effective": actual}, override_path=path)
    assert evidence["native_selection_mismatch"]["reasons"] == ["context_window_exceeded"]
    assert gate.evidence(plan, actual, provider="agy", override_path=path) == evidence
    plan["capability"]["estimated_context_tokens"] = 123456
    assert gate.evidence(plan, actual, provider="agy", override_path=path) == {}


def test_non_agy_override_has_no_implicit_agy_variants(tmp_path):
    from chancery.agents.models import context_window_tokens, model_origin

    path = tmp_path / "model-catalog.toml"
    path.write_text("""schema = "agent-chancery-model-catalog/v1"
[models.gemini-5-future]
providers = ["codex"]
origin = "google"
context_window_tokens = 123456
quota_group = "gemini"
""")
    assert context_window_tokens("gemini-5-future-xhigh", "agy", override_path=path) is None
    assert model_origin("gemini-5-future-xhigh", "agy", override_path=path) is None


def test_catalog_readback_full_summary_usage_and_invalid_catalog(default_lab):
    lab = default_lab
    _publish(lab.root, POLICY)
    lab.peers.plan("kimi", [*_open_acp("kimi", "work", model="kimi-code/k3.1-pro"), *_acp_answer("work", "ok")])
    mcp = lab.serve()
    task = mcp.dispatch(task_tier="general", estimated_context_tokens=300000)["task_id"]
    head = mcp.call("wait", task_id=task, seconds=5)
    assert head["business_outcome"] == "succeeded"
    path = lab.root / "model-catalog.toml"
    path.touch(mode=0o600)
    path.write_text('schema = "agent-chancery-model-catalog/v1"\n[models."k3.1-pro"]\ncontext_window_tokens = 299999')
    for view in ("full", "summary"):
        result = mcp.call("result", task_id=task, section="configuration", view=view)
        assert json.loads(result["text"])["native_selection_mismatch"]["reasons"] == ["context_window_exceeded"]
    args = ("state", "read", "--state-dir", lab.root, "--task-id", task, "--turn-id", head["turn_id"],
            "--section", "usage", "--limit", "16000")
    offline = lab.cli(*args)
    assert offline.returncode == 0, offline.stderr
    config = json.loads(json.loads(offline.stdout)["text"])["turn_configuration"]
    assert config["native_selection_mismatch"]["reasons"] == ["context_window_exceeded"]
    path.write_text("broken = [")
    for reply in (mcp.call("list_delegates"), mcp.call("info", section="agents", provider="agy", refresh=False),
                  mcp.call("result", task_id=task, section="configuration", view="summary"),
                  mcp.call("result", task_id=task, section="configuration")):
        assert reply["code"] == "policy_unavailable" and reply["reason"] == "model_catalog_invalid", reply
    failed = lab.cli(*args)
    assert failed.returncode == 1 and "model-catalog.toml" in failed.stderr and "Traceback" not in failed.stderr
    assert mcp.close() == 0
