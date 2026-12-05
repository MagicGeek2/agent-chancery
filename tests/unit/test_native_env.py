"""Child environments preserve user settings and omit transient host state."""

import json
import os
from time import monotonic_ns
from threading import Thread

import pytest

from chancery.agents import cc_switch
from chancery.hosts import codex_wire
from chancery.native import env
from chancery.native.codex.connection import child_environment
from chancery.native.env import clean_child_env, describe_env_sanitization, service_child_environment


def test_clean_environment_is_copied_without_edits():
    environment = {"PATH": "/bin", "SSL_CERT_FILE": "/enterprise/ca.pem", "HTTP_PROXY": "http://127.0.0.1:7890",
                   "NO_PROXY": "localhost", "GEMINI_API_KEY": "fixture", "GOOGLE_GEMINI_BASE_URL": "https://fixture"}
    child = clean_child_env(environment)
    assert child == environment and child is not environment
    assert describe_env_sanitization(environment) == {
        "host_variables_removed": 0, "certificate_variables_removed": 0, "proxy_variables_removed": 0,
        "proxy_association_ambiguous": False,
    }


def test_agy_temporary_certificate_and_matching_proxy_aliases_are_removed(tmp_path):
    certificate = tmp_path / "proxy_cert_fixture.pem"
    certificate.touch()
    persistent = {"HTTPS_PROXY": "http://persistent.invalid:8080", "https_proxy": "http://127.0.0.1:7890",
                  "REQUESTS_CA_BUNDLE": "/enterprise/ca.pem", "NO_PROXY": ".fixture.invalid",
                  "GEMINI_API_KEY": "fixture", "GOOGLE_GEMINI_BASE_URL": "https://fixture.invalid"}
    temporary = {"HTTP_PROXY": "http://127.0.0.1:53173", "http_proxy": "http://127.0.0.1:53173/",
                 "ANTIGRAVITY_CONVERSATION_ID": "synthetic", "AGY_CLI_AUTO_COMPACT_OVERRIDE": "synthetic",
                 "SSL_CERT_FILE": str(certificate), "CURL_CA_BUNDLE": str(certificate),
                 "NODE_EXTRA_CA_CERTS": str(certificate)}
    environment = persistent | temporary
    assert clean_child_env(environment) == persistent
    certificate.unlink()
    assert clean_child_env(environment) == persistent
    assert describe_env_sanitization(environment) == {
        "host_variables_removed": 2, "certificate_variables_removed": 3, "proxy_variables_removed": 2,
        "proxy_association_ambiguous": False,
    }
    for value in environment.values():
        assert value not in json.dumps(describe_env_sanitization(environment))


def test_fixed_loopback_proxy_survives_temporary_certificate():
    persistent = {"HTTP_PROXY": "http://127.0.0.1:7890", "HTTPS_PROXY": "http://127.0.0.1:7890",
                  "CURL_CA_BUNDLE": "/enterprise/missing.pem"}
    contaminated = persistent | {"SSL_CERT_FILE": "/tmp/proxy_cert_fixture.pem"}
    assert clean_child_env(contaminated) == persistent


def test_ambiguous_proxy_aliases_survive_even_with_temporary_certificate(caplog):
    persistent = {"HTTP_PROXY": "http://127.0.0.1:53173", "http_proxy": "http://127.0.0.1:54280"}
    ambiguous = persistent | {"SSL_CERT_FILE": "/tmp/proxy_cert_fixture.pem", "AGY_CLI_TEST": "fixture"}
    assert clean_child_env(ambiguous) == persistent
    assert describe_env_sanitization(ambiguous)["proxy_association_ambiguous"]
    [summary] = [record.getMessage() for record in caplog.records if record.name == env.__name__]
    assert "Retained proxy variables" in summary and "Removed 1 host variables and 1 certificate variables." in summary
    assert all(value not in summary for value in ambiguous.values() if len(value) > 10)


def test_non_agy_host_markers_do_not_trigger_proxy_removal():
    persistent = {"HTTPS_PROXY": "http://127.0.0.1:53173", "https_proxy": "http://127.0.0.1:53173",
                  "SSL_CERT_FILE": "/enterprise/missing.pem", "CODEX_HOME": "/custom/codex"}
    contaminated = persistent | {"CLAUDE_CODE_SESSION_ID": "fixture", "CLAUDECODE": "1", "ANTHROPIC_API_KEY": "fixture"}
    assert clean_child_env(contaminated) == persistent


def test_service_snapshot_is_shared_across_threads_and_keeps_host_process_in_place(monkeypatch, tmp_path):
    monkeypatch.setenv("NO_PROXY", "startup.fixture")
    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", "original-fixture")
    observed = []
    with service_child_environment():
        monkeypatch.setenv("NO_PROXY", "changed.fixture")
        worker = Thread(target=lambda: observed.append(child_environment(str(tmp_path))))
        worker.start()
        worker.join()
        child, = observed
        assert child["NO_PROXY"] == "startup.fixture" and child["CODEX_HOME"] == str(tmp_path)
        assert "ANTIGRAVITY_CONVERSATION_ID" not in child
        assert os.environ["ANTIGRAVITY_CONVERSATION_ID"] == "original-fixture"
        assert clean_child_env({"NO_PROXY": "explicit.fixture"}) == {"NO_PROXY": "explicit.fixture"}
    assert clean_child_env()["NO_PROXY"] == "changed.fixture"


@pytest.mark.parametrize("endpoint", ["127.0.0.1:1", "LOCALHOST:8080", "[::1]:443"])
def test_low_port_transient_proxy_uses_resolved_temp_origin_and_keeps_user_environment(tmp_path, monkeypatch, endpoint):
    temporary = tmp_path / "temporary"
    temporary.mkdir()
    monkeypatch.setattr(env, "_temporary_roots", lambda: (temporary.resolve(),))
    certificate = temporary / "PROXY_CERT_BRIDGE.PEM"
    certificate.touch()
    alias = tmp_path / "certificate-alias"
    alias.symlink_to(certificate)
    enterprise = tmp_path / "persistent" / certificate.name
    enterprise.parent.mkdir()
    enterprise.touch()
    persistent = {"SSL_CERT_FILE": str(enterprise), "HTTPS_PROXY": "http://localhost:7890",
                  "https_proxy": "http://fixed.invalid:8080", "NO_PROXY": "127.0.0.1",
                  "GEMINI_API_KEY": "fixture", "GOOGLE_GEMINI_BASE_URL": "https://fixture.invalid"}
    infected = {**persistent, "NODE_EXTRA_CA_CERTS": str(alias), "HTTP_PROXY": "http://" + endpoint,
                "http_proxy": "http://" + endpoint + "/", "AGY_CLI_TEST": "fixture"}
    assert clean_child_env(infected) == persistent
    certificate.unlink()
    assert clean_child_env(infected) == persistent
    assert describe_env_sanitization(infected)["proxy_variables_removed"] == 2


def test_same_name_in_stable_certificate_path_does_not_trigger_proxy_cleanup(tmp_path, monkeypatch):
    monkeypatch.setattr(env, "_temporary_roots", lambda: (tmp_path / "temporary",))
    certificate = tmp_path / "enterprise" / "PROXY_CERT_CORPORATE.PEM"
    certificate.parent.mkdir()
    certificate.touch()
    persistent = {"SSL_CERT_FILE": str(certificate), "http_proxy": "http://localhost:80",
                  "HTTP_PROXY": "http://localhost:80", "NO_PROXY": "internal"}
    assert clean_child_env({**persistent, "AGY_CLI_TEST": "fixture"}) == persistent


def test_multiple_paired_endpoints_are_ambiguous_at_any_port():
    persistent = {"HTTP_PROXY": "http://localhost:80", "http_proxy": "http://localhost:80",
                  "HTTPS_PROXY": "http://[::1]:55000", "https_proxy": "http://[::1]:55000"}
    infected = {**persistent, "SSL_CERT_FILE": "/tmp/PROXY_CERT_EXPIRED.PEM", "AGY_CLI_TEST": "fixture"}
    assert clean_child_env(infected) == persistent
    assert describe_env_sanitization(infected)["proxy_association_ambiguous"]


def test_lone_loopback_without_alias_agreement_remains_when_other_proxy_is_configured():
    persistent = {"HTTP_PROXY": "http://localhost:80", "HTTPS_PROXY": "http://proxy.invalid:80"}
    infected = {**persistent, "SSL_CERT_FILE": "/tmp/PROXY_CERT_EXPIRED.PEM", "AGY_CLI_TEST": "fixture"}
    assert clean_child_env(infected) == persistent
    assert describe_env_sanitization(infected)["proxy_association_ambiguous"]


def test_queue_and_guarded_reader_get_cleanup_environment(monkeypatch, tmp_path):
    monkeypatch.setenv("SSL_CERT_FILE", "/tmp/PROXY_CERT_EXPIRED.PEM")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:1")
    monkeypatch.setenv("ANTIGRAVITY_CONVERSATION_ID", "fixture")
    monkeypatch.setenv("NO_PROXY", "internal")
    monkeypatch.setenv("GEMINI_API_KEY", "fixture")
    calls = []

    def child(argv, *, env, **kwargs):
        import subprocess

        calls.append((argv, env))
        return subprocess.CompletedProcess(argv, 0, stdout=b'{}')

    monkeypatch.setattr(codex_wire.subprocess, "run", child)
    monkeypatch.setattr(cc_switch.sys, "platform", "darwin")
    codex_wire.Wire({}).enqueue("thread", "message", monotonic_ns() + 1_000_000_000)
    cc_switch.read_cards(timeout=1, db=tmp_path.resolve() / "cc-switch.db")
    assert len(calls) == 2 and "--guarded-child" in calls[-1][0]
    for _, child_env in calls:
        assert not ({"SSL_CERT_FILE", "HTTP_PROXY", "http_proxy", "ANTIGRAVITY_CONVERSATION_ID"} & child_env.keys())
        assert child_env["NO_PROXY"] == "internal" and child_env["GEMINI_API_KEY"] == "fixture"
