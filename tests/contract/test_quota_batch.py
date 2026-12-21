"""Prove overlap by withholding Codex's reply until the other probes have run."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path

import pytest

from chancery.state.generation import open_state
from tests.contract.mcp_cases import eventually
from tests.fixtures.platform import require_loopback
from tests.contract.test_control import _control, _refresh
from tests.contract.test_quota_interfaces import PRIVATE, _agy, _assert_codex_wire, _assert_reaped, _codex, _kimi, _wire, audit_result


@pytest.mark.parametrize("surface", ("control", "mcp"))
def test_batch_overlap_local_failure_and_scope(default_lab, surface):
    require_loopback()
    lab = default_lab
    codex = _codex(lab, mode="gate")
    kimi = _kimi(lab, "redirect")
    agy = _agy(lab)
    lab.env["KIMI_CODE_HOME"] = kimi.home
    options = ("--codex-binary", codex, "--kimi-binary", kimi.path, "--agy-binary", agy)
    calls, requests = agy.with_suffix(".calls"), Path(kimi.path).with_suffix(".requests")
    release = lab.directory / "release-quota"
    with ThreadPoolExecutor(max_workers=1) as pool:
        if surface == "control":
            with open_state(lab.root):
                pass
            future = pool.submit(_refresh, lab, *options, "--refresh-quota", "all",
                                 "--refresh-quota", "codex", expected=1)
        else:
            client = lab.serve(*options, client_name="claude-code")
            token = client.begin_call("info", section="quota", refresh=True, rpc_id="batch")
        try:
            eventually(lambda: _wire(codex), lambda items: len(items) == 3, timeout=3)
            eventually(lambda: requests.exists() and calls.exists(), bool, timeout=3)
            assert not release.exists()
            if surface == "control":
                assert not future.done()
            else:
                waiting = client.call("info", section="quota", refresh=False)
                assert waiting["quotas"]["codex"]["freshness"] == "unobserved"
        finally:
            release.touch()
        if surface == "control":
            response = future.result(timeout=5)
            assert set(response["refresh_errors"]) == {"kimi"}
            quotas = response["native_quota"]
        else:
            response = client.receive_call(token)
            quotas = response["quotas"]
            assert quotas["dsh"]["freshness"] == "unconfigured"
            audit = audit_result(client, "batch")
            assert audit["stage"] == "quota_probe" and audit["code"] == "partial"
            assert client.close() == 0
    assert PRIVATE not in json.dumps(response)
    for provider in ("codex", "agy"):
        assert quotas[provider]["freshness"] == "fresh" and quotas[provider]["last_attempt"]["outcome"] == "observed"
        assert quotas[provider]["quota_scope"] == "shared_modeb_cache"
    assert quotas["kimi"]["freshness"] == "unobserved"
    assert quotas["kimi"]["last_attempt"]["outcome"] == "failed"
    assert quotas["kimi"]["last_attempt"]["reason"] == "invalid_response"
    _assert_codex_wire(codex)
    assert requests.read_text().splitlines() == ["/api/v1/oauth/usage"]
    assert calls.read_text().splitlines() == ["usage --json"]
    _assert_reaped(int(codex.with_suffix(".pid").read_text()))
    _assert_reaped(int(agy.with_suffix(".pid").read_text()))
    _assert_reaped(int(Path(kimi.path).with_suffix(".endpoint").read_text().split()[0]))


def test_all_filters_temporary_restrictions_and_discards_revoked_replies(default_lab):
    lab = default_lab
    codex, agy = _codex(lab, mode="gate"), _agy(lab)
    options = ("--codex-binary", codex, "--agy-binary", agy)
    client = lab.serve(*options, client_name="claude-code")

    def deny(provider):
        result = lab.cli("policy", "override", "add", "deny", provider, "--duration", "1h", "--apply",
                         "--state-dir", lab.root, "--json")
        assert result.returncode == 0, result.stderr

    deny("agy")
    deny("kimi")
    token = client.begin_call("info", section="quota", refresh=True, rpc_id="batch")
    try:
        eventually(lambda: _wire(codex), lambda items: len(items) == 3, timeout=3)
        deny("codex")
    finally:
        (lab.directory / "release-quota").touch()
    quotas = client.receive_call(token)["quotas"]
    assert set(quotas) == {"dsh", "grok"}
    assert quotas["grok"]["freshness"] == "unconfigured" and "usage_cost" in quotas["grok"]
    assert client.close() == 0
    before = _control(lab, *options, "--refresh-quota", "all")
    assert all(row["reason"] == "policy_restricted" for row in before["native_quota"].values())
    assert "refresh_errors" not in before
    with open_state(lab.root) as state, state.read() as db:
        assert not db.execute("SELECT 1 FROM state_meta WHERE ns='inventory' AND k GLOB 'probe/quota-*'").fetchone()
    _assert_codex_wire(codex)
    assert not agy.with_suffix(".calls").exists()
