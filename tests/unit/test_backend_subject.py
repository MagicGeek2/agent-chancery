"""Only round-specific native evidence may establish a backend's effective vendor."""

import json
from dataclasses import replace

import pytest

from chancery.agents.catalog import ModelCombination, NativeObservation
from chancery.agents.subject import candidate_subject, model_origin, subject
from chancery.state.modeb_projection import operation_subject


@pytest.mark.parametrize("model,origin", [
    ("gemini-4-neon", "google"), ("gemini-4-hydrogen-xhigh", "google"),
    ("claude-sonnet-5-5-high", "anthropic"), ("claude-opus-5-5", "anthropic"),
    ("gpt-6.2-sol", "openai"), ("o4-mini", "openai"), ("kimi-code/k3.1-pro", "moonshot"),
    ("deepseek-v4.1-flash", "deepseek"), ("deepseek-flash", "deepseek"),
    ("gpt-6.1-sol", "openai"), ("gpt-6.1-terra", "openai"), ("gpt-6-astra", "openai"),
    ("gpt-6.2-astra", "openai"), ("deepseek-flash-local", None), ("gpt-6.1-sol-preview", None),
    ("deepseek-v4-pro", "deepseek"), ("gemini-pro-orchestrator", None),
    ("claude-opus-5-500", None), ("claude-sonnet-5-5-xhigh", None),
    ("gpt-6.2-sol-rewrite", None), ("gpt-made-up", None), ("o123", None),
    ("kimi-code/unknown", None), ("deepseek-local", None), (None, None), ([], None),
])
def test_only_exact_known_models_establish_an_origin(model, origin):
    assert model_origin(model) == origin


def test_candidates_have_no_implied_account_or_native_confirmation():
    menu = NativeObservation("time", combinations=(ModelCombination("claude-opus-5-5"),))
    candidate = candidate_subject("agy", "route-1", "claude-opus-5-5", menu)
    assert candidate == {
        "harness": {"value": "agy", "level": "declared"},
        "route": {"value": "route-1", "level": "declared"},
        "model": {"value": "claude-opus-5-5", "level": "catalog"},
        "model_origin": {"value": "anthropic", "level": "catalog"},
        "account_scope": {"value": "claude_gpt", "level": "declared"},
    }
    other = candidate_subject("agy", None, "gemini-4-neon", menu)
    failed = replace(menu, last_refresh_error={"reason": "timeout"})
    assert candidate_subject("agy", None, "claude-opus-5-5", failed)["model_origin"]["level"] == "declared"
    assert other["model_origin"] == {"value": "google", "level": "declared"}
    assert other["account_scope"]["value"] == "gemini"
    unknown = {"value": None, "level": "unknown"}
    assert candidate_subject("agy", None, "gpt-5", None)["account_scope"] == unknown
    assert candidate_subject("codex", None, None, None)["model_origin"] == unknown
    masked = subject("kimi", "/private/route", "private@invalid")
    assert masked["route"] == masked["model"] == masked["account_scope"] == unknown
    assert "private" not in json.dumps(masked)
    assert subject("codex", None, "../model")["model"] == unknown


def test_only_server_readback_for_this_operation_is_native():
    row = {"selection": json.dumps({"settings": {"resolved": {"model": "gemini-4-neon"}}, "route_id": "A"}),
           "operation_id": "op", "connection_id": "here", "provider": "agy", "turn_id": "turn"}
    fact = {"value": "claude-opus-5-5", "level": "server_reported", "source": "acp_config_readback",
            "native_ref": {"operation_id": "op", "connection_id": "here"}}
    config = {"effective": {"model": fact}}
    actual = operation_subject(row, config)
    assert actual["model_origin"] == {"value": "anthropic", "level": "native_confirmed"}
    assert actual["route"]["value"] == "A"
    requested = {"value": "google", "level": "declared"}
    assert operation_subject(row, {"thread_settings": config["effective"]})["model_origin"] == requested
    for override in ({"operation_id": "other"}, {"connection_id": "elsewhere"}, {"turn_id": None}):
        assert operation_subject({**row, **override}, config)["model_origin"] == requested
    fact["value"] = "other"
    assert operation_subject(row, config)["model_origin"] == {"value": None, "level": "unknown"}




def test_cached_menu_retains_provenance_but_cannot_certify_a_distinct_vendor(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from chancery.agents.routes import Route
    from chancery.api.identity import CallerIdentity
    from chancery.api.info import Info
    from chancery.common import utc_now
    from chancery.native.env import DelegationContext
    from chancery.policy.store import publish_policy, read_file
    from chancery.state.generation import open_state

    program = tmp_path / "codex"
    program.touch(mode=0o700)
    route = Route("codex", str(tmp_path), "", str(program), "test")
    context = DelegationContext(1, "parent", "allow")
    settings = {"agent_routes": {"codex": route}, "delegation_context": context}
    caller = CallerIdentity("codex", "handshake")
    observation = NativeObservation(utc_now(), combinations=(ModelCombination("gpt-5", "high"),))
    with open_state(tmp_path / "state") as state:
        policy = read_file(state.root)
        publish_policy(state, policy.data + b'\n[delegation.same_family]\nallow=["codex"]\nmax_depth=2\n'
                       b'require_distinct_model_origin=true\n', expected_revision=policy.revision, source="policy_edit")
        tasks = SimpleNamespace(state=state, confirmed_parent_origin=lambda family, current: "google")
        info = Info(None, settings, tasks, SimpleNamespace(connection_id="test"), queues=dict)
        monkeypatch.setattr(info, "_codex_observation", lambda *_args, **_kwargs: observation)

        def current():
            data = info.call({"section": "agents", "provider": "codex", "refresh": False}, caller=caller)
            catalog = data["catalogs"]["codex"]
            option, = catalog["combinations"]
            assert option["subject"]["model_origin"] == {"level": "catalog", "value": "openai"}
            return catalog, option

        successful, entry = current()
        assert entry["selectable"]
        observation = replace(observation, last_refresh_error={"reason": "native_catalog_timeout"})
        fallback, older = current()
        assert fallback["stale"] and fallback["observed_at"] == successful["observed_at"]
        assert older["subject"] == entry["subject"]
        assert not older["selectable"] and older["reason"] == "model_origin_unconfirmed"


@pytest.mark.parametrize("model,origin,group", [
    ("gemini-5-future", "google", "gemini"), ("claude-opus-6-0", "anthropic", "claude_gpt"),
])
def test_catalog_subject_and_gate(tmp_path, model, origin, group):
    from chancery.agents.models import model_catalog_path
    from chancery.policy import gate

    path = tmp_path / "model-catalog.toml"
    path.write_text(f'''schema = "agent-chancery-model-catalog/v1"
[models.{model}]
origin = "{origin}"
quota_group = "{group}"
''')
    path = model_catalog_path(tmp_path)
    quota = {"basis": "native_live", "groups": [{"group": group, "state": "exhausted"}]}
    for name in (model, model + "-xhigh"):
        facts = candidate_subject("agy", None, name, None, override_path=path)
        assert facts["account_scope"]["value"] == group and facts["model_origin"]["value"] == origin
        route = gate.candidate("agy", name, None, quota, {}, None, override_path=path)
        assert (route.model_origin, route.pool_key, route.blocker) == (origin, group, "quota_exhausted")
