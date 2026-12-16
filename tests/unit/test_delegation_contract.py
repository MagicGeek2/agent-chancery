"""Unit tests for ADR-0001/0002/0003 session/delegation decoupling, monotonic grants, and cache-safe headers."""

import pytest

from chancery.tasks.delegation_contract import (
    DelegationGrant,
    DelegationGrantError,
    SessionDelegationLink,
    attenuate_grant,
    authorize_mcp_tool,
    can_archive_on_close,
    render_followup_delta,
    render_initial_delegation_header,
)


def test_session_origin_and_user_intervention_vs_takeover():
    link = SessionDelegationLink(
        session_id="codex-t1",
        origin="chancery_created",
        delegation_id="del-1",
        deliver_to="lead",
    )
    assert can_archive_on_close(link.origin) is True

    # User supplementation keeps delivery owner and chancery_created origin.
    intervened = link.on_user_interaction(explicit_takeover=False)
    assert intervened.state == "user_intervened"
    assert intervened.deliver_to == "lead"
    assert intervened.origin == "chancery_created"

    # Explicit takeover upgrades ownership to user_owned and forbids archive on close!
    taken = intervened.on_user_interaction(explicit_takeover=True)
    assert taken.state == "taken_over"
    assert taken.deliver_to == "user"
    assert taken.origin == "user_owned"
    assert taken.close_effect()["archive_native_session"] is False
    assert taken.close_effect()["detach_delegation"] is True

    # External attached session NEVER archives on close.
    attached = SessionDelegationLink(
        session_id="codex-user-t9",
        origin="user_attached",
        delegation_id="del-9",
        deliver_to="lead",
    )
    assert attached.close_effect()["archive_native_session"] is False


def test_monotonic_attenuation_enforces_narrowing_and_user_grant_isolation():
    root = DelegationGrant(
        delegation_id="del-root",
        parent_delegation_id=None,
        depth=0,
        max_depth=2,
        deliver_to="user",
        workspace="/tmp/repo",
        permission_tier="workspace-write",
        re_delegate="allow",
        native_subagent="allow",
        user_granted_caps=frozenset({"git_commit", "persistent_mode"}),
        inheritable_user_caps=frozenset({"git_commit"}),
        lead_decisions=("use-readonly-review",),
    )

    # Valid narrowed child (same-family defaults re_delegate to deny!).
    child = attenuate_grant(
        root,
        child_delegation_id="del-1",
        deliver_to="del-root",
        workspace="/tmp/repo/src",
        permission_tier="read-only",
        same_family=True,
        forwarded_user_caps=frozenset({"git_commit"}),
        lead_decisions=("lead-picked-module-a",),
    )
    assert child.depth == 1
    assert child.re_delegate == "deny"
    assert child.user_granted_caps == frozenset({"git_commit"})
    assert child.inheritable_user_caps == frozenset()

    # Non-inheritable high-risk user grant (persistent_mode) cannot be forwarded.
    with pytest.raises(DelegationGrantError) as exc:
        attenuate_grant(
            root,
            child_delegation_id="del-bad-cap",
            deliver_to="del-root",
            workspace="/tmp/repo",
            permission_tier="workspace-write",
            same_family=False,
            forwarded_user_caps=frozenset({"persistent_mode"}),
        )
    assert exc.value.code == "user_grant_inheritance_denied"

    # Permission escalation rejected.
    with pytest.raises(DelegationGrantError) as exc:
        attenuate_grant(
            root,
            child_delegation_id="del-bad-perm",
            deliver_to="del-root",
            workspace="/tmp/repo",
            permission_tier="danger-full-access",
            same_family=False,
        )
    assert exc.value.code == "permission_escalation_denied"

    # Workspace escape rejected.
    with pytest.raises(DelegationGrantError) as exc:
        attenuate_grant(
            root,
            child_delegation_id="del-bad-ws",
            deliver_to="del-root",
            workspace="/tmp/other-repo",
            permission_tier="read-only",
            same_family=False,
        )
    assert exc.value.code == "workspace_escalation_denied"

    # Denied child cannot re-delegate.
    with pytest.raises(DelegationGrantError) as exc:
        attenuate_grant(
            child,
            child_delegation_id="del-2",
            deliver_to="del-1",
            workspace="/tmp/repo/src",
            permission_tier="read-only",
            same_family=False,
        )
    assert exc.value.code == "nested_delegation_denied"


def test_cache_friendly_headers_and_server_side_readonly_mcp_gate():
    grant = DelegationGrant(
        delegation_id="del-1",
        parent_delegation_id="del-0",
        depth=1,
        max_depth=2,
        deliver_to="del-0",
        workspace="/tmp/repo",
        permission_tier="workspace-write",
        re_delegate="deny",
        user_granted_caps=frozenset({"local_commit"}),
        lead_decisions=("focus-on-parser",),
    )

    # Initial header is deterministic across calls (zero volatile timestamps).
    h1 = render_initial_delegation_header(grant)
    h2 = render_initial_delegation_header(grant)
    assert h1 == h2
    assert "delegation_id=del-1" in h1
    assert "user_granted=local_commit" in h1
    assert "lead_decided=focus-on-parser" in h1

    # Unchanged followup emits ZERO delta (full KV cache preservation).
    assert render_followup_delta(grant, grant) is None

    # Narrowing permission or user intervention emits a compact tail delta.
    narrowed = DelegationGrant(
        delegation_id="del-1",
        parent_delegation_id="del-0",
        depth=1,
        max_depth=2,
        deliver_to="del-0",
        workspace="/tmp/repo",
        permission_tier="read-only",
        re_delegate="deny",
    )
    delta = render_followup_delta(grant, narrowed, user_intervened=True)
    assert delta is not None
    assert "permission=read-only" in delta
    assert "user_intervened_sync_scope_to_caller" in delta

    # Server-side MCP gate blocks dispatch/followup while preserving read-only self-query tools!
    assert authorize_mcp_tool(grant, "info") is None
    assert authorize_mcp_tool(grant, "status") is None
    denied = authorize_mcp_tool(grant, "dispatch")
    assert denied is not None
    assert denied["code"] == "nested_delegation_denied"
    assert denied["read_only_tools_allowed"] is True


def test_json_roundtrip_preserves_grant_types_and_delta_fields():
    from dataclasses import replace
    import json

    original = DelegationGrant("id", "parent", 1, 3, "parent", "workspace", re_delegate="allow",
                               user_granted_caps=frozenset({"b", "a"}), inheritable_user_caps=frozenset({"a"}),
                               lead_decisions=("check coverage",))
    saved = json.loads(json.dumps(original.to_dict()))
    assert saved["user_granted_caps"] == ["a", "b"]
    assert DelegationGrant.from_dict(saved) == original
    delta = render_followup_delta(original, replace(original, max_depth=2, inheritable_user_caps=frozenset()))
    assert "max_depth=2" in delta and "inheritable=none" in delta and "user_granted=" not in delta
