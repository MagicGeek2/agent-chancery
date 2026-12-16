"""Exercise policy selection and publication against the target SQL layout."""

from hashlib import sha256
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from chancery.agents.catalog import NativeObservation
from chancery.cli import main
from chancery.common import utc_now
from chancery.api.info import Info
from chancery.api.identity import CallerIdentity
from chancery.common import ToolError
from chancery.policy.config import InvalidPolicy, legacy_route_permissions, parse_policy
from chancery.policy.presentation import permission_dimensions
from chancery.policy.selection import RouteBinding, allowed_permissions, resolve_selection
from chancery.policy.store import (
    POLICY_LEASE, modeb_policy_lock, policy_snapshot, publish_policy,
)
from chancery.state.generation import open_state
from chancery.state.modeb_schema import read_meta


EXAMPLE = (Path(__file__).parents[1] / "fixtures" / "state" / "v026_policy.toml").read_bytes()
ROUTES = EXAMPLE.split(b"[defaults.agy]", 1)[0]
NETWORK = "workspace-write+network/never"


@pytest.fixture
def policy_root(tmp_path):
    with open_state(tmp_path / "state") as state:
        yield state


@pytest.fixture
def policy_cli_root(policy_root):
    return policy_root


def _permissions(selection):
    return {field: value for field, value in selection["settings"]["resolved"].items()
            if field.startswith("permissions.")}


def test_legacy_routes_keep_distinct_sets_and_fall_back_independently():
    policy = parse_policy(ROUTES)
    a = RouteBinding("legacy-a")
    b = RouteBinding("legacy-b")
    for route, pair in ((a, "workspace-write/never"), (b, "read-only/never")):
        migrated = policy.routes[route.route_id]["codex"]
        old = legacy_route_permissions(codex_pairs=[pair, pair])["codex"]
        assert set(migrated.allowed) == set(old["allowed"])
        assert migrated.default == old["default"] == "native/native"

    assert _permissions(resolve_selection(policy, "codex", binding=a)) == {
        "permissions.sandbox": "workspace-write", "permissions.approval_policy": "never",
    }
    selection = resolve_selection(policy, "codex", binding=b, permission_request={})
    assert _permissions(selection) == {"permissions.sandbox": "native", "permissions.approval_policy": "native"}
    assert selection["settings"]["sources"]["permissions.sandbox"] == "route_default"

    native = resolve_selection(policy, "codex", binding=a, permission_request={
        "sandbox": "native", "approval_policy": "native",
    })
    assert native["settings"]["explicit"]["permissions.sandbox"] == "native"
    assert native["settings"]["sources"]["permissions.sandbox"] == "explicit"
    with pytest.raises(ToolError) as denied:
        resolve_selection(policy, "codex", binding=b, permission_request={
            "sandbox": "workspace-write", "approval_policy": "never",
        })
    assert denied.value.code == "permission_not_allowed"
    assert denied.value.details["allowed_permissions"] == ["native/native", "read-only/never"]
    with pytest.raises(ToolError) as unbound:
        resolve_selection(policy, "codex")
    assert unbound.value.code == "policy_route_required"


def test_current_and_original_route_and_cli_flags_restrict_new_operations():
    policy = parse_policy(ROUTES)
    binding = RouteBinding("legacy-a", codex_pairs=("read-only/never",))
    allowed, fallback = allowed_permissions(policy, "codex", binding)
    assert allowed == ("native/native",)
    assert fallback == "native/native"

    with pytest.raises(ToolError) as denied:
        resolve_selection(policy, "codex", binding=RouteBinding("legacy-a"), original_route_id="legacy-b",
                          saved_permission="workspace-write/never", followup=True)
    assert denied.value.code == "permission_not_allowed"
    assert denied.value.details["allowed_permissions"] == ["native/native"]


def test_legacy_modes_are_explicit_and_only_narrow_approved_policy():
    policy = parse_policy(b"""schema = 1
[permissions.kimi]
allowed = ["yolo", "auto"]
default = "yolo"
""")
    assert _permissions(resolve_selection(policy, "kimi")) == {"permissions.mode": "yolo"}
    assert _permissions(resolve_selection(policy, "kimi", binding=RouteBinding(kimi_mode="auto"))) == {
        "permissions.mode": "auto",
    }
    with pytest.raises(ToolError) as denied:
        resolve_selection(policy, "kimi", binding=RouteBinding(kimi_mode="default"))
    assert denied.value.code == "permission_not_allowed"


def test_model_allow_and_deny_and_confirmed_inheritance():
    policy = parse_policy(EXAMPLE)
    model = "<KIMI_MODEL>"
    binding = RouteBinding("legacy-a")
    for args, code in (
        (dict(model="<BLOCKED_MODEL>", reasoning_effort="high"), "delegation_denied"),
        (dict(model=model, reasoning_effort="max"), "delegation_not_allowed"),
        (dict(model=model), "delegation_unresolved"),
        (dict(reasoning_effort="high"), "delegation_unresolved"),
    ):
        with pytest.raises(ToolError) as rejected:
            resolve_selection(policy, "kimi", binding=binding, **args)
        assert rejected.value.code == code
    selection = resolve_selection(policy, "kimi", binding=binding, followup=True, reasoning_effort="high",
                                  confirmed={"model": {"value": model}})
    assert selection["settings"]["inherited"] == {"model": model}
    assert selection["settings"]["sources"]["model"] == "prior_confirmed"
    assert selection["progress_interval_seconds"] is None
    agy = resolve_selection(policy, "agy", binding=binding)
    assert agy["settings"]["resolved"] == {
        "model": "<AGY_FAMILY>", "reasoning_effort": "high", "permissions.mode": "native",
    }
    assert agy["progress_interval_seconds"] == 600


@pytest.mark.parametrize("provider", ["kimi", "dsh", "agy"])
def test_codex_fields_do_not_make_other_providers_require_evidence(provider):
    policy = parse_policy(f"""schema=1
[delegation]
allow = [{{provider="codex", model="review", effort="high", service_tier="standard"}}, "{provider}"]
deny = ["codex/blocked/max"]
""".encode())
    selection = resolve_selection(policy, provider)
    assert set(selection["settings"]["resolved"]) == {"permissions.mode"}


@pytest.mark.parametrize(("rules", "args", "field"), [
    ('allow = ["codex/review"]', {}, "model"),
    ('allow = [{provider="codex", effort="high"}]', {}, "reasoning_effort"),
    ('deny = ["codex/blocked/max"]', {"model": "different"}, "reasoning_effort"),
    ('deny = [{provider="codex", service_tier="priority"}]', {}, "service_tier"),
])
def test_only_fields_constrained_for_the_selected_provider_are_required(rules, args, field):
    policy = parse_policy(f"schema=1\n[delegation]\n{rules}".encode())
    with pytest.raises(ToolError) as rejected:
        resolve_selection(policy, "codex", **args)
    assert rejected.value.code == "delegation_unresolved"
    assert rejected.value.details["missing_fields"] == [field]


def test_service_tier_selection_uses_the_unique_policy_tier_and_checks_the_confirmed_tier():
    policy = parse_policy(b"""schema=1
[delegation]
allow = [{provider="codex", model="review", service_tier="standard"}]
deny = [{provider="codex", service_tier="priority"}]
""")
    observation = NativeObservation(utc_now(), default_service_tier="priority")
    first = resolve_selection(policy, "codex", model="review", observation=observation)["settings"]
    assert first["resolved"]["service_tier"] == "standard"
    assert first["sources"]["service_tier"] == "policy_default"
    assert "reasoning_effort" not in first["resolved"]
    continued = resolve_selection(policy, "codex", model="review", followup=True,
                                   confirmed={"service_tier": {"value": "standard"}})["settings"]
    assert continued["inherited"]["service_tier"] == "standard"
    assert continued["sources"]["service_tier"] == "prior_confirmed"
    with pytest.raises(ToolError) as rejected:
        resolve_selection(policy, "codex", model="review", followup=True,
                          confirmed={"service_tier": {"value": "priority"}})
    assert rejected.value.code == "delegation_denied"


def test_ambiguous_tiers_do_not_pick_an_arbitrary_default():
    policy = parse_policy(b"""schema=1
[delegation]
allow = [
    {provider="codex", service_tier="standard"},
    {provider="codex", service_tier="priority"},
]
""")
    with pytest.raises(ToolError) as rejected:
        resolve_selection(policy, "codex")
    assert rejected.value.details["missing_fields"] == ["service_tier"]
    observed = NativeObservation(utc_now(), default_service_tier="priority")
    selection = resolve_selection(policy, "codex", observation=observed)["settings"]
    assert selection["resolved"]["service_tier"] == "priority"
    assert selection["sources"]["service_tier"] == "native_default"

@pytest.mark.parametrize("contents", [
    'schema = true',
    'schema = 1\n[permissions.claude]\ndefault = "native"',
    'schema = 1\n[permissions.agy]\ndefault = "skip"',
    'schema = 1\n[permissions.codex]\nallowed = ["native/native", "workspace-write+network/on-request"]',
    'schema = 1\n[routes.a.permissions.codex]\nallowed = ["native/native"]',
    'schema = 1\n[notifications]\nprogress_interval_seconds = 299',
    'schema = 1\n[defaults.agy]\nunknown_field = 1',
    'schema = 1\n[delegation]\nallow = "agy"',
])
def test_invalid_policy_documents_are_rejected(contents):
    with pytest.raises(InvalidPolicy):
        parse_policy(contents.encode())


def test_omitted_allow_is_open_and_empty_allow_denies():
    assert parse_policy(b"schema = 1").allow is None
    with pytest.raises(ToolError) as rejected:
        resolve_selection(parse_policy(b"schema = 1\n[delegation]\nallow = []"), "codex")
    assert rejected.value.code == "delegation_not_allowed"


def test_permission_evidence_reports_agy_boundary_and_codex_network():
    agy = permission_dimensions("agy", "auto-approve")
    assert "workspace edit succeeded automatically" in agy["file_writes"]["description"]
    assert "outside edit requested approval" in agy["approval_callbacks"]["description"]
    assert "one-time allow and deny" in agy["per_request_elevation"]["description"]
    assert agy["network"] == {"description": "unknown", "source": None}
    codex = permission_dimensions("codex", NETWORK)
    assert "denied sibling writes" in codex["file_writes"]["description"]
    assert "networkAccess enabled" in codex["network"]["description"]
    assert {value["description"] for value in permission_dimensions("kimi", "default").values()} == {"unknown"}


def test_publication_tracks_raw_revision_and_rejects_stale_edits(policy_root):
    path = policy_root.root / "policy.toml"
    initial = path.read_bytes()
    path.unlink()
    with pytest.raises(ToolError) as missing:
        policy_snapshot(policy_root)
    assert missing.value.details["reason"] == "policy_missing"

    path.write_bytes(initial)
    path.chmod(0o600)
    first = policy_snapshot(policy_root).revision
    assert first == sha256(initial).hexdigest()
    changed = b"schema = 1\n[delegation]\nmax_active = 2\n"
    published = publish_policy(policy_root, changed, expected_revision=first, source="policy_edit")
    assert policy_snapshot(policy_root) == published
    with pytest.raises(InvalidPolicy, match="changed since preview"):
        publish_policy(policy_root, b"schema = 1\n", expected_revision=first, source="policy_default")
    assert policy_snapshot(policy_root) == published
    path.write_bytes(changed + b"# externally edited\n")
    with pytest.raises(ToolError) as mismatch:
        policy_snapshot(policy_root)
    assert mismatch.value.details["reason"] == "policy_revision_mismatch"
    invalid_policy = b"not a policy"
    path.write_bytes(invalid_policy)
    revision = sha256(invalid_policy).hexdigest()
    with policy_root.write() as tx:
        tx.put_meta("policy", "current", {"v": 1, "revision": revision, "sha256": revision})
    with pytest.raises(ToolError) as invalid:
        policy_snapshot(policy_root)
    assert invalid.value.details["reason"] == "policy_invalid"


def test_admission_snapshot_holds_the_lease_used_by_policy_publish(policy_root):
    with modeb_policy_lock(policy_root):
        assert policy_root.leases.try_acquire("policy", POLICY_LEASE) is None
    with policy_root.leases.try_acquire("policy", POLICY_LEASE):
        pass


def test_info_policy_is_read_only_and_reports_route_fallback(policy_root):
    revision = publish_policy(policy_root, ROUTES, expected_revision=policy_snapshot(policy_root).revision,
                              source="policy_edit").revision
    info = Info(None, {"route_id": "legacy-b"}, SimpleNamespace(state=policy_root), None, queues=lambda: None)
    view = info.call({"section": "policy", "provider": "codex"}, caller=CallerIdentity("claude", "handshake"))
    assert view["revision"] == revision
    assert view["state_root_id"] == policy_root.generation.state_root_id
    assert view["permissions"]["codex"]["effective"] == {
        "default": "native/native", "allowed": ["native/native", "read-only/never"], "source": "route_default",
    }
    assert (policy_root.root / "policy.toml").read_bytes() == ROUTES
    with policy_root.read() as db:
        assert read_meta(db, "policy", "current")["revision"] == revision


def test_cli_default_rejects_unapproved_mode_and_edits_approved_value(policy_cli_root, capsys):
    policy_root = policy_cli_root
    content = ROUTES + b"# keep this comment\n"
    publish_policy(policy_root, content, expected_revision=policy_snapshot(policy_root).revision, source="policy_edit")
    state = ["--state-dir", str(policy_root.root)]
    assert main(["policy", *state, "default", "codex", NETWORK]) == 1
    assert "not approved" in capsys.readouterr().err
    assert (policy_root.root / "policy.toml").read_bytes() == content
    assert main(["policy", "default", "codex", "read-only/never", *state]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["source"] == "committed"
    assert result["permissions"]["codex"]["default"] == "read-only/never"
    assert b"# keep this comment" in (policy_root.root / "policy.toml").read_bytes()


def test_cli_edit_previews_before_write(policy_cli_root, monkeypatch, tmp_path, capsys):
    policy_root = policy_cli_root
    first = policy_snapshot(policy_root).revision
    path = policy_root.root / "policy.toml"
    editor = tmp_path / "edit.py"
    editor.write_text("""import pathlib, sys
edited = pathlib.Path(sys.argv[1])
edited.write_bytes(edited.read_bytes() + b"[delegation]\\nmax_active = 2\\n")
""")
    monkeypatch.delenv("VISUAL", raising=False)
    monkeypatch.setenv("EDITOR", f'"{sys.executable}" "{editor}"')
    argv = ["policy", "edit", "--state-dir", str(policy_root.root)]

    def decide(approval):
        def confirm(prompt):
            assert prompt == "Publish this policy? [y/N] "
            before = capsys.readouterr().out
            assert "--- policy.toml (current)" in before
            assert "+max_active = 2" in before
            assert sha256(path.read_bytes()).hexdigest() == first
            return approval
        return confirm

    monkeypatch.setattr("builtins.input", decide("n"))
    assert main(argv) == 0
    assert sha256(path.read_bytes()).hexdigest() == first
    monkeypatch.setattr("builtins.input", decide("yes"))
    assert main(argv) == 0
    assert json.loads(capsys.readouterr().out)["source"] == "committed"
    assert policy_snapshot(policy_root).document.max_active == 2


def test_capability_catalog_is_optional_and_strict():
    from chancery.policy.capabilities import CapabilityCatalog

    assert parse_policy(b"schema=1").capabilities == CapabilityCatalog()
    policy = parse_policy(b'schema=1\n[capabilities]\ntiers=[{id="dev",qualified=[{model="x"}]}]')
    assert policy.capabilities.tiers["dev"].matches("x", "high")
    with pytest.raises(InvalidPolicy, match="capabilities"):
        parse_policy(b"schema=1\n[capabilities]\ntier=[]")
