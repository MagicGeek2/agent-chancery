"""Offline checks for the Grok Build executor and ACP boundaries."""

from subprocess import CompletedProcess, TimeoutExpired

import pytest

from chancery.agents.catalog import ModelCombination, NativeObservation
from chancery.common import ToolError, utc_now
from chancery.native import Adapter, NativeError, grok
from chancery.policy.config import INITIAL_POLICY, parse_policy
from chancery.policy.selection import RouteBinding, resolve_selection
from chancery.usage.modeb import grok_prompt_usage
from chancery.usage.pricing import Pricing


@pytest.mark.parametrize(("mode", "flags"), [
    ("read-only", "--sandbox read-only --deny Edit --deny Write --deny Bash"),
    ("workspace-write", "--sandbox workspace --always-approve"),
    ("full-access", "--sandbox off --always-approve"),
    ("ask", "--sandbox workspace --permission-mode default"),
])
def test_args_and_environment(tmp_path, monkeypatch, mode, flags):
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setenv("GROK_CONFIG_PATH", "strip-me")
    monkeypatch.setenv("GROK_HOME", str(tmp_path))
    (tmp_path / "agent").touch(mode=0o755)
    adapter = Adapter("grok", {"grok_permission_mode": mode}, str(tmp_path))
    assert adapter.argv == ["grok", "--no-memory", "--no-subagents", "--deny", "MCPTool(agent_chancery__*)",
                            *flags.split(), "agent", "--no-leader", "stdio"]
    assert "GROK_CONFIG_PATH" not in adapter.env and adapter.env["GROK_HOME"] == str(tmp_path)
    assert len(grok.GROK_ISOLATION_ENV) == 12 and grok.GROK_ISOLATION_ENV.items() <= adapter.env.items()
    allowed = Adapter("grok", {"grok_binary": str(tmp_path / "custom"), "grok_home": tmp_path / "other",
                               "worker_delegation": {"grant": {"native_subagent": "allow"},
                                                     "nested_delegation": "allow"}}, str(tmp_path))
    assert allowed.argv == [str(tmp_path / "custom"), "--no-memory", "--sandbox", "workspace", "--always-approve",
                            "agent", "--no-leader", "stdio"]
    assert allowed.home_ref == allowed.env["GROK_HOME"] == str(tmp_path / "other")


@pytest.mark.parametrize(("flag", "model", "response"), [
    (True, "CIST", "local"), (False, "future", "local"), (1, "future", "local"),
    (True, "future", "refused"), (True, "future", "mismatch"), (True, "future", "ok"), (False, "id", "ok"),
])
def test_live_selection(flag, model, response, tmp_path):
    adapter = Adapter("grok", {"model": model, "grok_home": tmp_path}, str(tmp_path))
    sent = []

    def rpc(method, params):
        if method == "initialize":
            return {"protocolVersion": 1}, {}
        if method == "session/new":
            return {"sessionId": "abc", "models": {"_meta": {"acceptsUnlistedModelIds": flag}},
                    "configOptions": [{"id": "model", "currentValue": "id",
                                       "options": [{"value": "id", "name": "CIST"}]}]}, {}
        assert method == "session/set_config_option" and params["configId"] == "model"
        sent.append(params["value"])
        if response == "refused":
            raise NativeError("Invalid params", origin="native_rpc_error", raw_error={"code": -32602})
        return {"configOptions": [{"id": "model", "currentValue": model if response == "ok" else "id"}]}, {}

    if response == "ok":
        assert adapter.open(rpc, None, lambda *_: None)["effective_model"] == model
    else:
        with pytest.raises(NativeError):
            adapter.open(rpc, None, lambda *_: None)
    assert sent == ([] if response == "local" else [model])
    assert adapter.canonical_model_id("CIST") is None


def test_admission_requires_unlisted_opt_in():
    policy = parse_policy(INITIAL_POLICY)
    menu = NativeObservation(utc_now(), combinations=(ModelCombination("id"),), model_names=(("id", "CIST"),))
    assert menu.model_id("CIST", "grok") == "CIST"
    with pytest.raises(ToolError, match="rejected"):
        resolve_selection(policy, "grok", model="new-id", binding=RouteBinding(), observation=menu)


def test_delete_is_bounded_and_scoped(monkeypatch):
    def run(argv, **kwargs):
        assert argv == ["grok", "sessions", "delete", "test-id"]
        assert kwargs["timeout"] <= 5 and "GROK_CONFIG_PATH" not in kwargs["env"]
        assert grok.GROK_ISOLATION_ENV.items() <= kwargs["env"].items()
        return CompletedProcess(argv, 1, b"Session not found")

    monkeypatch.setattr(grok.subprocess, "run", run)
    for session in ("--all", "../test", "", "a/b", "abc\n", None):
        assert not grok.delete_session("grok", session, origin="chancery_created", env={})
    for origin in ("user_owned", "user_attached", None):
        assert not grok.delete_session("grok", "test-id", origin=origin, env={})
    assert grok.delete_session("grok", "test-id", origin="chancery_created", env={"GROK_CONFIG_PATH": "forbidden"})

    def timeout(*args, **kwargs):
        raise TimeoutExpired(args, 5)

    monkeypatch.setattr(grok.subprocess, "run", timeout)
    assert not grok.delete_session("grok", "test-id", origin="chancery_created", env={})


def test_aggregate_usage_and_price():
    usage = {"modelId": "grok-4.6", "inputTokens": 300000, "outputTokens": 10, "totalTokens": 300010,
             "cachedReadTokens": 100000, "reasoningTokens": 2, "cacheCreationTokens": 3, "modelCalls": 2}
    parts, model, billing = grok_prompt_usage({"_meta": {"usage": usage}})
    assert billing["model_calls"] == 2 and model == "grok-4.6"
    assert parts["uncached_input_tokens"] == 200000 and parts["cache_read_tokens"] == 100000
    assert parts["reasoning_output_tokens"] == 2 and parts["cache_creation_input_tokens"] == 3
    price = Pricing().price("grok", model, utc_now(), parts, billing)
    assert float(price["cost_usd"]) == 0.45006
    for invalid in (300001, -1, True, 2**64):
        parts, _, _ = grok_prompt_usage({"_meta": {**usage, "cachedReadTokens": invalid}})
        assert parts["uncached_input_tokens"] is None and parts["cache_read_tokens"] is None


def test_user_setup_passes_only_configured_grok_home(tmp_path):
    from chancery.agents.routes import resolve_routes
    from chancery.agents.user_setup import _user_entry

    home = str(tmp_path / "custom")
    routes = resolve_routes({"grok_home": home}, env={"HOME": str(tmp_path), "PATH": ""})

    def args():
        return _user_entry("claude", None, tmp_path / "root", tmp_path / "command",
                           routes, str(tmp_path), None, False)["args"]

    argv = args()
    assert argv.count("--grok-home") == 1 and argv[argv.index("--grok-home") + 1] == home
    del routes["grok"]
    assert "--grok-home" not in args()


@pytest.mark.parametrize("label", [{}, {"name": None}, {"name": ""}])
def test_available_model_name_cannot_pass_as_unlisted_id(tmp_path, label):
    adapter = Adapter("grok", {"model": "CIST", "grok_home": tmp_path}, str(tmp_path))

    def rpc(method, params):
        if method == "initialize":
            return {"protocolVersion": 1}, {}
        assert method == "session/new"
        return {"sessionId": "abc", "models": {"_meta": {"acceptsUnlistedModelIds": True},
                                                "availableModels": [{"modelId": "id", "name": "CIST"}]},
                "configOptions": [{"id": "model", "currentValue": "id",
                                   "options": [{"value": "id", **label}]}]}, {}

    with pytest.raises(NativeError, match="unique native option"):
        adapter.open(rpc, None, lambda *_: None)
    assert adapter.session_model_menu()[1] == (("id", "CIST"),)


def test_probe_late_session_is_deleted_after_shutdown(monkeypatch, tmp_path):
    import json
    from chancery.agents import probe

    clock = [0.0]
    events = []

    class Transport:
        def __init__(self, argv, cwd, env, receive, **kwargs):
            self.receive = receive

        def start(self):
            pass

        def send(self, raw):
            rpc = json.loads(raw)
            if rpc["method"] == "initialize":
                result = {"protocolVersion": 1}
            else:
                assert rpc["method"] == "session/new"
                clock[0] = 1.75  # observation deadline 1.5, final deadline 2
                result = {"sessionId": "late"}
            self.receive(b"frame", {"jsonrpc": "2.0", "id": rpc["id"], "result": result})

        def shutdown(self, **kwargs):
            events.append("shutdown")
            return {"process_started": True, "resources_released": True}

    def delete(binary, session, *, origin, env):
        events.append((session, origin))
        return True

    monkeypatch.setattr(probe, "monotonic", lambda: clock[0])
    monkeypatch.setattr(probe, "Transport", Transport)
    monkeypatch.setattr(grok, "delete_session", delete)
    assert probe.probe_grok_auth("grok", cwd=tmp_path, env={}, timeout=2)["status"] == "timeout"
    assert events == ["shutdown", ("late", "chancery_created")]


def test_unverified_menu_is_not_observed():
    from chancery.agents.catalog import public_catalog

    menu = NativeObservation(utc_now(), combinations=(ModelCombination("id"),), catalog_status="unverified",
                             catalog_reason="session_cleanup_unconfirmed")
    catalog = public_catalog("grok", menu, policy=parse_policy(INITIAL_POLICY), binding=RouteBinding())
    assert catalog["status"] == "unverified" and catalog["reason"] == "session_cleanup_unconfirmed"


def test_zero_usage_is_not_settled_even_with_model_calls():
    usage = {"inputTokens": 0, "cachedReadTokens": 0, "cacheCreationTokens": 0, "outputTokens": 0,
             "reasoningTokens": 0, "totalTokens": 0, "modelCalls": 1, "modelId": "id"}
    assert grok_prompt_usage({"_meta": {"usage": usage}}) is None
    assert grok_prompt_usage({"_meta": {"usage": {**usage, "outputTokens": 1}}}) is not None


def test_grok_multicall_context_meta_total_does_not_invalidate_usage():
    """Real grok >= 2.0.21 ACP responses report final context occupancy in top-level `_meta.totalTokens`
    while `_meta.usage` reports cumulative prompt-aggregate totals across all `modelCalls`."""
    usage = {
        "modelId": "grok-4.6",
        "inputTokens": 42469,
        "outputTokens": 110,
        "totalTokens": 42579,
        "cachedReadTokens": 22016,
        "cacheCreationTokens": 0,
        "reasoningTokens": 0,
        "modelCalls": 2,
    }
    meta = {
        "modelId": "grok-4.6",
        "inputTokens": 42469,
        "outputTokens": 110,
        "totalTokens": 21551,  # final context window size (< cumulative 42579)
        "cachedReadTokens": 22016,
        "reasoningTokens": 0,
        "usage": usage,
    }
    parts, model, billing = grok_prompt_usage({"_meta": meta})
    assert model == "grok-4.6"
    assert not billing.get("invalid_counters")
    assert billing["model_calls"] == 2
    assert parts["total_tokens"] == 42579
    assert parts["input_tokens"] == 42469
    assert parts["uncached_input_tokens"] == 42469 - 22016
    assert parts["cache_read_tokens"] == 22016
    assert parts["output_tokens"] == 110
    price = Pricing().price("grok", model, utc_now(), parts, billing)
    assert price["cost_usd"] is not None

    # Single-call mismatch must still be rejected.
    single_call_usage = {**usage, "modelCalls": 1}
    parts_single, _, billing_single = grok_prompt_usage({"_meta": {**meta, "usage": single_call_usage}})
    assert billing_single.get("invalid_counters") is True
    assert parts_single["total_tokens"] is None and parts_single["uncached_input_tokens"] is None

    # When `_meta.usage` omits `modelCalls` and top-level `_meta` sets `modelCalls: 1` (or both omit it),
    # a conflicting `totalTokens` must still fail closed.
    usage_no_calls = {k: v for k, v in usage.items() if k != "modelCalls"}
    for extra_meta in ({"modelCalls": 1}, {}):
        parts_nc, _, billing_nc = grok_prompt_usage({"_meta": {**meta, **extra_meta, "usage": usage_no_calls}})
        assert billing_nc.get("invalid_counters") is True
        assert parts_nc["total_tokens"] is None and parts_nc["uncached_input_tokens"] is None

    # Context total exceeding cumulative total or wrong type/bool must still be rejected.
    for bad_meta_total in (42580, -1, True, 2**64, "21551"):
        bad_parts, _, bad_billing = grok_prompt_usage({"_meta": {**meta, "totalTokens": bad_meta_total}})
        assert bad_billing.get("invalid_counters") is True
        assert bad_parts["total_tokens"] is None and bad_parts["uncached_input_tokens"] is None

    # Non-totalTokens field mismatch between `_meta` and `_meta.usage` must still be rejected.
    bad_out_parts, _, bad_out_billing = grok_prompt_usage({"_meta": {**meta, "outputTokens": 99}})
    assert bad_out_billing.get("invalid_counters") is True
    assert bad_out_parts["total_tokens"] is None
