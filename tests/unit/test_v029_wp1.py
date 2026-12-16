from contextlib import closing
from dataclasses import replace
import json
from types import SimpleNamespace

import pytest

from chancery.agents import codex_catalog, probe
from chancery.agents.catalog import NativeObservation
from chancery.agents.routes import Route, program_file_identity
from chancery.api.audit import AuditCall, AuditLog
from chancery.api.identity import CallerIdentity
import chancery.api.info as info_api
from chancery.api.schema import TOOL_SCHEMAS, validate
from chancery.common import ToolError, dumps, utc_now
from chancery.policy.config import Posture, Role, parse_policy
from chancery.policy.presentation import policy_report, quote_excerpt
from chancery.state.generation import open_state as State
from chancery.tasks.reads import _summary_configuration


@pytest.mark.parametrize("text,expected", [
    ("review", "review"),
    ('review "quoted"', 'review "quoted"'),
    ("token=fixture-only", "[redacted]"),
])
def test_policy_roles_have_plain_values_after_json_round_trip(text, expected):
    policy = replace(parse_policy(b"schema=1"), roles=(Role(text, (), text),))
    snapshot = SimpleNamespace(document=policy, revision="revision", changed_at="time", source="test")
    [role] = json.loads(dumps(policy_report(snapshot, view="full")))["delegation"]["roles"]
    assert role == {"scenario": expected, "note": expected, "prefer": []}
    assert "roles" not in policy_report(snapshot, view="summary")["delegation"]


def test_policy_roles_keep_the_display_safety_limits():
    prefix = '"<>&`\n\t\x00\x1b\u202e'
    escaped = r'"\u003c\u003e\u0026\u0060\u000a\u0009\u0000\u001b\u202e'
    text = prefix + "x" * 250
    policy = replace(parse_policy(b"schema=1"), roles=(Role(text, (), text), Role("x" * 90 + " bearer fixture", (), None)))
    snapshot = SimpleNamespace(document=policy, revision="revision", changed_at="time", source="test")
    first, secret = policy_report(snapshot)["delegation"]["roles"]
    assert first["scenario"] == escaped + "x" * (80 - len(prefix)) + "…"
    assert first["note"] == escaped + "x" * (240 - len(prefix)) + "…"
    assert secret == {"scenario": "[redacted]", "note": None, "prefer": []}
    assert quote_excerpt('foo "bar"<&', 40) == r'"foo \"bar\"\u003c\u0026"'
    assert quote_excerpt("token=fixture-only", 40) == '"[redacted]"'


@pytest.mark.parametrize("text", [
    "OPENAI_API_KEY=fixture", "DEEPSEEK_API_KEY=fixture", "GITHUB_TOKEN=fixture",
    "AUTH_TOKEN=fixture", "DB_PASSWORD=fixture", "CLIENT_SECRET=fixture",
    'payload {"token": "fixture"}', '{"OPENAI_API_KEY": "fixture"}', r'{\"token\": \"fixture\"}', "Bearer fixture-only",
    "sk-fixture", "ghp_fixture", "gho_fixture", "ghu_fixture", "ghs_fixture", "ghr_fixture",
    "github_pat_fixture", "xoxb-fixture", "xoxp-fixture", "xoxa-fixture", "xoxr-fixture", "xoxs-fixture",
    "AIzaFixtureOnly", "AKIAFixtureOnly", "ASIAFixtureOnly", "eyJmaXh0dXJl.e30.fixture",
    "-----BEGIN PRIVATE KEY-----\nfixture", "-----BEGIN OPENSSH PRIVATE KEY-----\nfixture",
    "-----BEGIN PGP PRIVATE KEY BLOCK-----\nfixture",
    "https://fixture-user:fixture-pass@example.test", "https://fixture-user:p%40ss@example.test",
    "redis://:fixture-pass@example.test",
    "ＤＢ＿ＰＡＳＳＷＯＲＤ＝fixture", "ｇｈｐ＿fixture",
    "%22token%22%3A%20%22fixture%22", "Bearer+fixture-only", "sk%2Dfixture",
    "https%3A%2F%2Ffixture%3Afixture%40example.test", "ｇｈｐ％５Ｆfixture", "ghp%EF%BC%BFfixture", "sk%252Dfixture",
])
def test_display_redacts_credentials_in_roles_and_posture(text):
    policy = replace(parse_policy(b"schema=1"), roles=(Role("review", (), text),),
                     posture={"codex": Posture("balanced", text)})
    snapshot = SimpleNamespace(document=policy, revision="revision", changed_at="time", source="test")
    report = policy_report(snapshot)["delegation"]
    assert report["roles"][0]["note"] == report["posture"]["codex"]["note"] == "[redacted]"
    assert quote_excerpt(text, 40) == '"[redacted]"'


@pytest.mark.parametrize("model_source,effort_source,source", [
    ("effective", "effective", "effective"),
    ("requested", "requested", "requested"),
    ("unknown", "unknown", "unknown"),
    ("effective", "requested", "mixed"),
    ("requested", "effective", "mixed"),
    ("unknown", "effective", "mixed"),
    ("requested", "unknown", "mixed"),
])
def test_task_summary_reports_each_source_when_configuration_evidence_differs(model_source, effort_source, source):
    row = {
        "effective_model": "effective-model" if model_source == "effective" else None,
        "requested_model": "requested-model" if model_source != "unknown" else None,
        "effective_reasoning_effort": "high" if effort_source == "effective" else None,
        "requested_reasoning_effort": "medium" if effort_source != "unknown" else None,
    }
    fields = _summary_configuration(row)
    assert fields == {
        "config_source": source,
        "model": row["effective_model"] or row["requested_model"],
        "reasoning_effort": row["effective_reasoning_effort"] or row["requested_reasoning_effort"],
        **({"model_source": model_source, "reasoning_effort_source": effort_source} if source == "mixed" else {}),
    }


@pytest.mark.parametrize("tool,arguments,field,reason", [
    ("info", {"view": "summary"}, "view", "requires_policy_section"),
    ("info", {"section": "calls", "view": "full"}, "view", "requires_policy_section"),
    ("info", {"section": "agents", "view": "summary"}, "view", "requires_policy_section"),
    ("info", {"section": "policy", "view": "unknown"}, "view", "invalid_choice"),
    ("info", {"section": "agents", "refresh": False}, "refresh", "requires_directed_agents_section"),
    ("info", {"section": "policy", "provider": "codex", "refresh": True}, "refresh", "requires_directed_agents_section"),
    ("info", {"section": "agents", "provider": "codex", "refresh": 0}, "refresh", "expected_boolean"),
    ("info", {"section": "agents", "provider": "agy", "refresh": "false"}, "refresh", "expected_boolean"),
    ("tasks", {"view": None}, "view", "invalid_choice"),
])
def test_read_options_only_accept_their_documented_shape(tool, arguments, field, reason):
    with pytest.raises(ToolError) as error:
        validate(tool, arguments)
    assert error.value.code == "invalid_params"
    assert error.value.details == {"field": field, "reason": reason}


def test_read_options_are_discoverable_and_keep_existing_defaults():
    for tool in ("info", "tasks"):
        validate(tool, {})
        assert TOOL_SCHEMAS[tool]["properties"]["view"]["default"] == "full"
    validate("info", {"section": "policy", "view": "summary"})
    validate("info", {"section": "agents", "provider": "codex", "refresh": False})
    validate("tasks", {"view": "summary"})


def test_codex_catalog_retries_after_its_failure_cooldown(tmp_path, monkeypatch):
    binary = tmp_path / "codex"
    binary.touch(mode=0o700)
    route = Route("codex", str(tmp_path), "", str(binary), "test")
    info = info_api.Info(None, {"agent_routes": {"codex": route}}, SimpleNamespace(state=None), None, queues=dict)
    clock, probes = [0.0], []

    def timed_out(argv, workspace, env):
        probes.append(argv[0])
        return NativeObservation(utc_now(), catalog_status="unverified", catalog_reason="native_catalog_timeout",
                                 program=(argv[0], "cli", program_file_identity(argv[0])))

    monkeypatch.setattr(info_api, "monotonic", lambda: clock[0])
    monkeypatch.setattr(codex_catalog, "read_codex_catalog", timed_out)
    assert info._codex_observation(route, workspace=tmp_path) is None
    first = info._codex_observation(route, workspace=tmp_path, query=True)
    clock[0] = info_api.CODEX_CATALOG_FAILURE_SECONDS - 0.01
    assert info._codex_observation(route, workspace=tmp_path, query=True) is first
    assert len(probes) == 1
    clock[0] = info_api.CODEX_CATALOG_FAILURE_SECONDS
    assert info._codex_observation(route, workspace=tmp_path, query=True) is not first
    assert len(probes) == 2


def test_catalog_audit_replaces_unknown_status_and_reason_before_persisting(tmp_path, monkeypatch):
    args = {"section": "agents", "provider": "codex", "refresh": True}
    binary = tmp_path / "codex"
    binary.touch(mode=0o700)
    route = Route("codex", str(tmp_path), "", str(binary), "test")
    monkeypatch.setattr(codex_catalog, "read_codex_catalog", lambda argv, *_a, **_kw: NativeObservation(
        utc_now(), catalog_status="unrecognized_status", catalog_reason="unrecognized_reason",
        program=(argv[0], "cli", program_file_identity(argv[0])),
    ))
    from chancery.state.modeb_audit import AuditCall as ModeBCall, ModeBAuditLog
    with closing(State(tmp_path / "state")) as state:
        audit = ModeBAuditLog(state)
        caller = CallerIdentity("claude", "handshake")
        info = info_api.Info(None, {"agent_routes": {"codex": route}}, SimpleNamespace(state=state), audit, queues=dict)
        call = ModeBCall(audit, "catalog", "info", args, {}, {}, 0, 0, caller=caller)
        body = info.call(args, caller=caller, on_catalog_probe=call.record_catalog_probe)
        call.body(body, False, read_args=args)
        kind, output, _ = call.publication()
        assert kind == "mutation" and output["stage"] == "catalog_probe"
        assert output["code"] == call._output["catalog_reason"] == "unknown"
        assert "unrecognized_" not in json.dumps(output)
        with state.write() as tx:
            call.ensure_durable(tx)
            tx.publish_call_audit(call.invocation_id, output)
        with state.read() as db:
            saved = db.execute("SELECT output_json FROM call_audit WHERE invocation_id=?", (call.invocation_id,))
            assert json.loads(saved.fetchone()[0])["code"] == "unknown"


def test_agy_catalog_audits_only_probes_this_call_started(tmp_path, monkeypatch):
    binary = tmp_path / "agy"
    binary.touch(mode=0o700)
    route = Route("agy", str(tmp_path), "acp", str(binary), "test")
    monkeypatch.setattr(probe, "probe_agy_models", lambda *_a, **_kw: {"status": "timeout", "observed_at": utc_now()})
    monkeypatch.setattr(probe, "probe_agy_auth", lambda *_a, **_kw: {
        "status": "authenticated", "observed_at": utc_now(), "source": "agy_auth_fixture",
    })
    with closing(State(tmp_path / "state")) as state:
        info = info_api.Info(None, {"agent_routes": {"agy": route}}, SimpleNamespace(state=state), None, queues=dict)
        outcomes = []
        args = {"query": True, "authenticate": True,
                "on_catalog_probe": lambda status, reason: outcomes.append((status, reason))}
        _, first = info._agy_catalog(route, **args)
        assert first["last_failure_reason"] == "agy_menu_timed_out"
        assert outcomes == [("timeout", "agy_menu_timed_out")]

        info._agy_catalog(route, **args)
        assert len(outcomes) == 1
        monkeypatch.setattr(probe, "AGY_AUTH_TTL_SECONDS", 0)
        _, cached_menu = info._agy_catalog(route, **args)
        assert cached_menu["last_failure_reason"] == "agy_menu_timed_out"
        assert outcomes[-1] == ("authenticated", None) and len(outcomes) == 2
