"""Executor registration is independent of host, route and quota probe support."""

from types import SimpleNamespace

import pytest

from chancery import providers, release
from chancery.agents import cc_switch, probe, quota_service
from chancery.agents.quota import NATIVE_SOURCES, QuotaResult
from chancery.agents.routes import resolve_routes
from chancery.api.schema import PERMISSION_EXAMPLES, TOOL_SCHEMAS, validate
from chancery.common import ToolError
from chancery.native.adapter import provider_status
from chancery.policy.config import INITIAL_POLICY, InvalidPolicy, PERMISSION_MODES, parse_policy
from chancery.policy.selection import RouteBinding, resolve_permissions


MODES = ("workspace-write", "read-only", "full-access", "ask")
DISPATCH = {"provider": "grok", "workspace": ".", "instruction": "test", "request_key": "example"}


def test_roles_and_discovery(tmp_path):
    assert providers.EXECUTOR_PROVIDERS == ("codex", "kimi", "dsh", "agy", "grok")
    assert providers.CALLER_HOSTS == ("claude", "codex", "kimi", "dsh", "agy")
    assert release.CLIENTS == set(providers.CALLER_HOSTS)  # Standalone bootstrap cannot import chancery.
    assert providers.HARNESSES == (*providers.EXECUTOR_PROVIDERS, "claude-code")
    assert providers.ACP_PROVIDERS == ("kimi", "dsh", "agy", "grok")
    assert providers.NATIVE_QUOTA_PROVIDERS == tuple(NATIVE_SOURCES) == ("codex", "kimi", "agy")
    assert providers.QUOTA_PROVIDERS == ("codex", "kimi", "agy", "dsh", "grok")
    assert providers.PROVIDER_DISPLAY_NAMES["grok"] == "Grok Build"
    assert providers.CC_SWITCH_APP_TYPES["grok"] == "grokbuild"
    for provider, app in providers.CC_SWITCH_APP_TYPES.items():
        assert providers.CC_SWITCH_PROVIDERS[app] == provider
    for tool in ("info", "tasks"):
        assert TOOL_SCHEMAS[tool]["properties"]["provider"]["enum"] == list(providers.EXECUTOR_PROVIDERS)
    assert TOOL_SCHEMAS["dispatch"]["properties"]["provider"]["enum"] == [*providers.EXECUTOR_PROVIDERS, "auto"]
    assert PERMISSION_EXAMPLES["grok"] == {"mode": "read-only"}
    assert cc_switch.FAMILIES == set(providers.CC_SWITCH_PROVIDERS)
    assert providers.ADAPTED_EXECUTORS == providers.EXECUTOR_PROVIDERS
    (tmp_path / "agent").touch(mode=0o755)
    route = resolve_routes({}, env={"PATH": str(tmp_path), "HOME": str(tmp_path)})["grok"]
    assert route.path is None and route.home == str(tmp_path / ".grok") and route.profile == "acp"
    assert not provider_status("grok", {"grok_binary": str(tmp_path / "missing")})["available"]
    assert probe.VERSION_LINE.fullmatch("grok 2.0.21 [unified]")
    assert probe.VERSION_LINE.fullmatch("grok 2.0.21 (87734434fd21, public 1.0.112) [unified]")
    assert probe.VERSION_LINE.fullmatch("grok 2.0.21")
    assert not probe.VERSION_LINE.fullmatch("grok 2.0.21 (token=secret)")


def test_old_policy_does_not_implicitly_authorize_extra_modes():
    old = parse_policy(b'schema = 1\n[permissions.agy]\ndefault = "native"\n')
    assert old.permissions["grok"].allowed == ("workspace-write",)
    assert old.permissions["grok"].default == "workspace-write"
    for mode in MODES[1:]:
        with pytest.raises(ToolError):
            resolve_permissions(old, "grok", RouteBinding(), {"mode": mode})
    with pytest.raises(InvalidPolicy):
        parse_policy(b'schema = 1\n[permissions.grok]\nallowed = ["yolo"]\n')


@pytest.mark.parametrize("mode", MODES)
def test_grok_modes(mode):
    policy = parse_policy(INITIAL_POLICY)
    assert policy.permissions["grok"].allowed == PERMISSION_MODES["grok"] == MODES
    assert policy.permissions["grok"].default == "workspace-write"
    assert resolve_permissions(policy, "grok", RouteBinding(), {"mode": mode})[0] == {"permissions.mode": mode}
    validate("dispatch", DISPATCH | {"permissions": {"mode": mode}})


@pytest.mark.parametrize("permissions", [{"sandbox": "read-only"}, {"approval_policy": "never"}, {"mode": "native"}])
def test_refuse_other_provider_permissions(permissions):
    with pytest.raises(ToolError):
        validate("dispatch", DISPATCH | {"permissions": permissions})


@pytest.mark.parametrize("family", ["grok", "dsh", "unknown", "claude"])
def test_unsupported_quota_never_probes_agy(monkeypatch, family):
    monkeypatch.setattr(quota_service, "probe_agy_quota", lambda *a, **k: pytest.fail("misrouted probe"))
    service = quota_service.QuotaService({}, RouteBinding())
    assert service._probe(SimpleNamespace(family=family), None, 0) == QuotaResult(reason="unsupported", probed=False)
