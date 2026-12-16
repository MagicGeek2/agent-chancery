"""Unit tests for machine-readable capability gates and zero-silent-downgrade routing."""

import tomllib

import pytest

from chancery.policy.capabilities import (
    Capabilities,
    RouteCandidate,
    SelectionRequest,
    evaluate_selection,
    parse_capabilities,
    verify_native_selection,
)
from chancery.policy.config import InvalidPolicy


SAMPLE_TOML = """
[capabilities]

[[capabilities.tiers]]
id = "engineering_review"
qualified = [
  { model = "gpt-6.3-astra", effort = "high" },
  { model = "claude-opus-5-5", effort = "high" },
  { model = "gemini-4-pro", effort = "high" },
]

[[capabilities.tiers]]
id = "fast_research"
qualified = [
  { model = "claude-haiku-4-5", effort = "medium" },
  { model = "kimi-k2.5", effort = "medium" },
]

[[capabilities.hard_bans]]
selector = { provider = "kimi" }
disallowed_tiers = ["engineering_review", "final_acceptance"]
reason = "Kimi is banned from final engineering review"

[[capabilities.hard_bans]]
selector = { model = "claude-haiku-*" }
max_context_tokens = 100000
reason = "Claude Haiku degrades above 100K context"

[[capabilities.caveats]]
selector = { model = "gpt-6.3-astra" }
conditions = ["screenshot_visual_inspection"]
code = "screenshot_accuracy_caveat"
note = "Known screenshot inspection caveat"
"""


def _caps():
    return parse_capabilities(tomllib.loads(SAMPLE_TOML)["capabilities"])


def test_parse_capabilities_roundtrip_and_compact_serialization():
    caps = _caps()
    assert set(caps.tiers) == {"engineering_review", "fast_research"}
    assert len(caps.hard_bans) == 2
    assert len(caps.caveats) == 1
    compact = caps.to_compact_dict()
    assert [t["id"] for t in compact["tiers"]] == ["engineering_review", "fast_research"]
    assert "note" not in compact["tiers"][0]
    assert parse_capabilities(None) == Capabilities.empty()
    assert Capabilities.empty().to_compact_dict() == {}


@pytest.mark.parametrize(
    "raw",
    [
        {"unknown_key": []},
        {"tiers": [{"id": "BAD ID", "qualified": [{"model": "x"}]}]},
        {"tiers": [{"id": "dup", "qualified": [{"model": "x"}]}, {"id": "dup", "qualified": [{"model": "y"}]}]},
        {"tiers": [{"id": "empty", "qualified": []}]},
        {"hard_bans": [{"selector": {}, "disallowed_tiers": ["a"], "reason": "x"}]},
        {"hard_bans": [{"selector": {"provider": "unknown"}, "disallowed_tiers": ["a"], "reason": "x"}]},
        {"hard_bans": [{"selector": {"provider": "kimi"}, "reason": "missing condition"}]},
        {"hard_bans": [{"selector": {"model": "claude-haiku-*"}, "max_context_tokens": 0, "reason": "bad"}]},
        {"caveats": [{"selector": {"model": "x"}, "code": "BAD CODE", "note": "n"}]},
    ],
)
def test_parse_capabilities_rejects_invalid_schemas(raw):
    with pytest.raises(InvalidPolicy):
        parse_capabilities(raw)


def test_never_silently_downgrades_when_all_qualified_are_exhausted():
    caps = _caps()
    candidates = [
        RouteCandidate(
            provider="codex", model="gpt-6.3-astra", effort="high",
            model_origin="openai", quota_state="exhausted", remaining_percent=0.0,
            resets_at="2026-12-14T12:00:00Z",
        ),
        RouteCandidate(
            provider="agy", model="claude-opus-5-5", effort="high",
            model_origin="anthropic", eligible=False, blocker="override_denied",
        ),
        # Unqualified high-quota model MUST NOT be silently picked!
        RouteCandidate(
            provider="kimi", model="kimi-k2.5", effort="medium",
            model_origin="moonshot", quota_state="healthy", remaining_percent=99.0,
        ),
        # Lower effort of same model MUST NOT be silently picked!
        RouteCandidate(
            provider="codex", model="gpt-6.3-astra", effort="low",
            model_origin="openai", quota_state="healthy", remaining_percent=95.0,
        ),
    ]
    outcome = evaluate_selection(caps, candidates, SelectionRequest(task_tier="engineering_review"))
    assert outcome.status == "blocked"
    assert outcome.selected is None
    assert outcome.error_code == "qualified_pool_exhausted"
    compact = outcome.to_compact_dict()
    assert len(compact["blocked_qualified"]) == 2
    assert {row["blocker"] for row in compact["blocked_qualified"]} == {"quota_exhausted", "override_denied"}
    assert "selected" not in compact


def test_stage2_optimizes_quota_and_cost_strictly_inside_qualified_pool():
    caps = _caps()
    candidates = [
        RouteCandidate(
            provider="codex", model="gpt-6.3-astra", effort="high",
            model_origin="openai", quota_state="caution", remaining_percent=18.0,
            exhausts_before_reset=True, cost_rank=0.0,
        ),
        RouteCandidate(
            provider="agy", model="claude-opus-5-5", effort="high",
            model_origin="anthropic", quota_state="healthy", remaining_percent=82.0,
            pacing_ratio=0.4, cost_rank=0.0,
        ),
    ]
    outcome = evaluate_selection(caps, candidates, SelectionRequest(task_tier="engineering_review"))
    assert outcome.status == "selected"
    assert outcome.selected is not None
    assert (outcome.selected.provider, outcome.selected.model) == ("agy", "claude-opus-5-5")


def test_hard_ban_blocks_explicit_request_and_context_threshold():
    caps = _caps()
    # Explicit Kimi engineering_review request is blocked even if Kimi is healthy.
    kimi = [RouteCandidate(provider="kimi", model="kimi-k2.5", effort="medium", model_origin="moonshot", quota_state="healthy")]
    outcome = evaluate_selection(
        caps,
        [RouteCandidate(provider="kimi", model="gpt-6.3-astra", effort="high", model_origin="openai", quota_state="healthy")],
        SelectionRequest(task_tier="engineering_review", requested_provider="kimi"),
    )
    assert outcome.status == "blocked"
    assert outcome.error_code == "capability_banned"

    # Haiku works at 50K context, banned above 100K context.
    haiku_and_kimi = [
        RouteCandidate(provider="agy", model="claude-haiku-4-5", effort="medium", model_origin="anthropic", quota_state="healthy", remaining_percent=95.0),
        *kimi,
    ]
    small = evaluate_selection(caps, haiku_and_kimi, SelectionRequest(task_tier="fast_research", estimated_context_tokens=50_000))
    assert small.status == "selected" and small.selected.model == "claude-haiku-4-5"

    large = evaluate_selection(caps, haiku_and_kimi, SelectionRequest(task_tier="fast_research", estimated_context_tokens=120_000))
    assert large.status == "selected" and large.selected.model == "kimi-k2.5"
    assert large.blocked_qualified[0]["blocker"] == "capability_banned"


def test_review_cross_vendor_uses_model_origin_enabling_same_harness_agy_gemini_to_claude():
    caps = _caps()
    candidates = [
        RouteCandidate(provider="agy", model="gemini-4-pro", effort="high", model_origin="google", quota_state="healthy", remaining_percent=95.0),
        RouteCandidate(provider="agy", model="claude-opus-5-5", effort="high", model_origin="anthropic", quota_state="healthy", remaining_percent=70.0),
    ]
    outcome = evaluate_selection(
        caps,
        candidates,
        SelectionRequest(
            task_tier="engineering_review",
            purpose="review",
            author_model_origin="google",
            cross_vendor="prefer",
        ),
    )
    assert outcome.status == "selected"
    assert outcome.selected is not None
    assert (outcome.selected.provider, outcome.selected.model) == ("agy", "claude-opus-5-5")
    assert outcome.review_gap is None


def test_review_never_silently_falls_back_to_same_vendor_and_tracks_explicit_gap():
    caps = _caps()
    candidates = [
        RouteCandidate(provider="codex", model="gpt-6.3-astra", effort="high", model_origin="openai", quota_state="exhausted"),
        RouteCandidate(provider="agy", model="claude-opus-5-5", effort="high", model_origin="anthropic", eligible=False, blocker="override_denied"),
        RouteCandidate(provider="agy", model="gemini-4-pro", effort="high", model_origin="google", quota_state="healthy", remaining_percent=80.0),
    ]
    # Default prefer mode MUST block instead of silently falling back to same-vendor!
    blocked = evaluate_selection(
        caps,
        candidates,
        SelectionRequest(task_tier="engineering_review", purpose="review", author_model_origin="google", cross_vendor="prefer"),
    )
    assert blocked.status == "blocked"
    assert blocked.error_code == "cross_vendor_review_unavailable"
    assert len(blocked.same_vendor_candidates) == 1
    assert blocked.same_vendor_candidates[0]["model"] == "gemini-4-pro"

    # Explicit opt-in under prefer succeeds and marks review_gap.
    explicit = evaluate_selection(
        caps,
        candidates,
        SelectionRequest(
            task_tier="engineering_review",
            purpose="review",
            author_model_origin="google",
            cross_vendor="prefer",
            allow_same_vendor_fallback=True,
        ),
    )
    assert explicit.status == "selected"
    assert explicit.selected.model == "gemini-4-pro"
    assert explicit.review_gap == "same_vendor_fallback"

    # Required mode refuses even with allow_same_vendor_fallback=True.
    required = evaluate_selection(
        caps,
        candidates,
        SelectionRequest(
            task_tier="engineering_review",
            purpose="review",
            author_model_origin="google",
            cross_vendor="required",
            allow_same_vendor_fallback=True,
        ),
    )
    assert required.status == "blocked"
    assert required.error_code == "cross_vendor_review_unavailable"
    assert required.same_vendor_candidates == blocked.same_vendor_candidates


def test_review_session_isolation_is_hard_gate_and_caveats_surface_on_condition():
    caps = _caps()
    not_isolated = [
        RouteCandidate(provider="codex", model="gpt-6.3-astra", effort="high", model_origin="openai", session_isolated=False, quota_state="healthy"),
    ]
    blocked = evaluate_selection(
        caps,
        not_isolated,
        SelectionRequest(task_tier="engineering_review", purpose="review", author_model_origin="google"),
    )
    assert blocked.status == "blocked"
    assert blocked.error_code == "review_isolation_unavailable"

    isolated = [
        RouteCandidate(provider="codex", model="gpt-6.3-astra", effort="high", model_origin="openai", session_isolated=True, quota_state="healthy"),
    ]
    with_caveat = evaluate_selection(
        caps,
        isolated,
        SelectionRequest(
            task_tier="engineering_review",
            conditions=("screenshot_visual_inspection",),
        ),
    )
    assert with_caveat.status == "selected"
    assert with_caveat.caveats == ({"code": "screenshot_accuracy_caveat", "note": "Known screenshot inspection caveat"},)


def test_verify_native_selection_catches_silent_host_downgrade():
    caps = _caps()
    assert (
        verify_native_selection(
            requested_model="gpt-6.3-astra",
            requested_effort="high",
            observed_model="gpt-6.3-astra",
            observed_effort="high",
            capabilities=caps,
            task_tier="engineering_review",
        )
        is None
    )
    mismatch = verify_native_selection(
        requested_model="gpt-6.3-astra",
        requested_effort="high",
        observed_model="gpt-6.3-astra",
        observed_effort="low",
        capabilities=caps,
        task_tier="engineering_review",
    )
    assert mismatch is not None
    assert mismatch["code"] == "native_selection_mismatch"
    assert "effort_changed" in mismatch["reasons"]
    assert "outside_qualified_tier" in mismatch["reasons"]


def test_none_still_requires_explicit_same_vendor_consent():
    candidates = [RouteCandidate("codex", "gpt-6-astra", "high", "openai")]
    request = dict(author_model_origin="openai", purpose="review", cross_vendor="none")
    assert evaluate_selection(_caps(), candidates, SelectionRequest(**request)).error_code == (
        "cross_vendor_review_unavailable"
    )
    approved = SelectionRequest(**request, allow_same_vendor_fallback=True)
    assert evaluate_selection(_caps(), candidates, approved).review_gap == "same_vendor_fallback"


def test_tier_only_dispatch_uses_verified_menu_without_replacing_pinned_targets(tmp_path):
    from types import SimpleNamespace

    from chancery.agents.catalog import ModelCombination, NativeObservation
    from chancery.common import ToolError, utc_now
    from chancery.policy.config import parse_policy
    from chancery.state.generation import open_state
    from chancery.tasks.modeb import ModeBTaskService as TaskService

    menu = NativeObservation(utc_now(), default_model="gemini-4-neon", default_effort="high",
                             combinations=(ModelCombination("gemini-4-neon", "high"),
                                           ModelCombination("claude-opus-5-5", "high")))
    policy = parse_policy(b'''schema=1
[[capabilities.tiers]]
id="review"
qualified=[{model="gemini-4-neon",effort="high"},{model="claude-opus-5-5",effort="high"}]
''')
    caller = SimpleNamespace(family="agy")
    intent = {"purpose": "review", "cross_vendor": "required", "task_tier": "review"}
    with open_state(tmp_path / "state") as state, state.read() as db:
        service = SimpleNamespace(state=state, settings={}, modeb_projection=True, delegation_context=SimpleNamespace(depth=1),
                                  confirmed_parent_origin=lambda family, context: "google")

        def resolve(**params):
            return TaskService._resolve_dispatch(service, db, policy, "agy", caller, intent, observation=menu, **params)

        assert resolve()["settings"]["resolved"]["model"] == "claude-opus-5-5"
        with pytest.raises(ToolError) as exc:
            resolve(model="gemini-4-neon")
        assert exc.value.code == "cross_vendor_review_unavailable"
        with pytest.raises(ToolError) as exc:
            resolve(model="claude-opus-5-5", reasoning_effort="low")
        assert exc.value.code == "qualified_pool_exhausted"
