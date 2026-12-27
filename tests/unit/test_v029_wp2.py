"""Legacy posture diagnostics, recent local usage and Codex's read-only quota hint."""

from contextlib import closing
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path
import sys
from textwrap import dedent
from types import SimpleNamespace

import pytest

from chancery.agents import codex_catalog
from chancery.common import dumps, fingerprint, utc_microseconds
from chancery.policy.config import IGNORED_AGY, InvalidPolicy, parse_policy
from chancery.policy.presentation import policy_report
from chancery.state.generation import open_state
from chancery.policy.store import publish_policy, read_file
from chancery.state.modeb_store import ReserveRequest, UsageUnit
from chancery.state.modeb_usage import usage_stream
from chancery.state.types import AdmissionKey
from chancery.usage.recent import modeb_recent_usage
from tests.contract.test_hosts import _child_patch
from tests.unit.test_modeb_cli_inspectors import _bind, _reserve


@pytest.fixture(name="lab")
def _lab_with_checkout_source(lab):
    # A borrowed interpreter may have a different checkout installed.
    lab.env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    return lab


def test_legacy_posture_is_ignored_with_diagnostic_and_cli_subcommand_retired(lab):
    assert parse_policy(b"schema=1").diagnostics == ()
    legacy = b"""
schema=1
[delegation.posture]
codex = {tier="workhorse", note="Main pool"}
kimi = {tier="conserve"}
"""
    parsed = parse_policy(legacy)
    assert any("delegation.posture is retired" in d for d in parsed.diagnostics)
    snapshot = SimpleNamespace(document=parsed, revision="fixture", changed_at="time", source="test")
    for view in ("summary", "full"):
        report = json.loads(dumps(policy_report(snapshot, view=view)))
        assert "posture" not in report["delegation"]
        assert any("delegation.posture is retired" in d for d in report["diagnostics"])
    # Malformed non-table posture still fails validation cleanly.
    with pytest.raises(InvalidPolicy, match="delegation.posture must be a table"):
        parse_policy(b'schema=1\n[delegation]\nposture = "workhorse"\n')
    with pytest.raises(InvalidPolicy, match="delegation.posture must be a table"):
        parse_policy(b'schema=1\n[delegation]\nposture = "workhorse"\n', include_agy=False)
    # include_agy=False tolerates empty or agy-only legacy posture tables without failing.
    assert parse_policy(b"schema=1\n[delegation.posture]\n", include_agy=False).diagnostics == ()
    agy_only = parse_policy(b'schema=1\n[delegation.posture.agy]\ntier="conserve"\n', include_agy=False)
    assert any("delegation.posture is retired" in d for d in agy_only.diagnostics)
    # CLI `policy posture` subcommand is retired.
    retired = lab.cli("policy", "posture", "--state-dir", lab.root, "codex", "balanced")
    assert retired.returncode == 2


USAGE_NOW = datetime(2026, 1, 2, 12, tzinfo=UTC)


def _delegated_usage(state, root, session, samples, *, provider="codex"):
    operation = _reserve(state, session, root, provider=provider, stamp=utc_microseconds(USAGE_NOW))
    with _bind(state, operation) as (ref, _, _), state.write() as tx:
        if provider == "codex":
            tx._db.execute("UPDATE task SET session_scope=? WHERE task_id=?",
                           (dumps([provider, "fixture", session]), ref.task_id))
        for index, (hours, tokens, status) in enumerate(samples):
            parts = {} if tokens is None else {"total_tokens": tokens}
            stamp = utc_microseconds(USAGE_NOW - timedelta(hours=hours)) if hours is not None else None
            tx.apply_usage(UsageUnit(session, str(index), "unit", "provider", status, 0, parts,
                                     ref=ref, native_us=stamp))


def _import_codex_usage(tx, session, samples, *, selected=True):
    stream = usage_stream("codex", "codex-rollout", (session,))
    members = []
    for index, (at, tokens) in enumerate(samples):
        tx.apply_usage(UsageUnit(stream, str(index), "unit", "codex-rollout", "settled", 0,
                                 {"total_tokens": tokens}, native_us=utc_microseconds(at)))
        members.append(f"unit:{index}")
    tx.apply_usage(UsageUnit(stream, "scope", "scope", "codex-rollout", "settled", 0, basis={
        "provider": "codex", "scope": {"caller_session_id": session}, "selected": members if selected else [],
        "baseline": [] if selected else members,
    }))


def test_recent_usage_windows_count_operations_and_known_tokens(tmp_path):
    with open_state(tmp_path / "state") as state:
        with state.read() as db:
            assert modeb_recent_usage(db, now=USAGE_NOW) == {}
        _delegated_usage(state, tmp_path, "recent", [(0, 100, "settled"), (5, 20, "partial"), (2, 900, "conflict")])
        _delegated_usage(state, tmp_path, "older", [(6, 200, "settled")])
        _delegated_usage(state, tmp_path, "future", [(-1, 900, "settled"), (None, 900, "settled")])
        _delegated_usage(state, tmp_path, "missing", [(4, None, "partial")], provider="kimi")
        _delegated_usage(state, tmp_path, "counted", [(8, 40, "settled")], provider="kimi")
        _delegated_usage(state, tmp_path, "expired", [(25, 900, "settled")], provider="dsh")
        with state.write() as tx:
            _import_codex_usage(tx, "selected", [(USAGE_NOW - timedelta(hours=24), 30)])
            _import_codex_usage(tx, "baseline", [(USAGE_NOW - timedelta(hours=3), 900)], selected=False)
        with state.read() as db:
            assert modeb_recent_usage(db, now=USAGE_NOW) == {
                "codex": {"runs_5h": 1, "runs_24h": 3, "tokens_5h": 120, "tokens_24h": 350},
                "kimi": {"runs_5h": 1, "runs_24h": 2, "tokens_5h": 0, "tokens_24h": 40},
            }


def test_recent_usage_includes_app_server_snapshots_without_a_rollout(tmp_path):
    with open_state(tmp_path / "state") as state:
        _delegated_usage(state, tmp_path, "first-thread", [(h, n, "settled") for h, n in ((2, 13), (4, 17), (6, 7),
                                                                                     (25, 800), (-1, 900))])
        _delegated_usage(state, tmp_path, "second-thread", [(24, 11, "settled")])
        _delegated_usage(state, tmp_path, "unknown-usage", [(1, None, "partial")])
        with state.read() as db:
            assert modeb_recent_usage(db, now=USAGE_NOW) == {
                "codex": {"runs_5h": 2, "runs_24h": 3, "tokens_5h": 30, "tokens_24h": 48},
            }


def test_recent_usage_counts_each_imported_rollout_session_once(tmp_path):
    with open_state(tmp_path / "state") as state:
        with state.write() as tx:
            _import_codex_usage(tx, "caller", [(USAGE_NOW - timedelta(hours=hours), tokens)
                                               for hours, tokens in ((1, 12), (2, 30), (6, 8))])
            _import_codex_usage(tx, "other-caller", [(USAGE_NOW - timedelta(hours=10), 14)])
        with state.read() as db:
            assert modeb_recent_usage(db, now=USAGE_NOW) == {
                "codex": {"runs_5h": 1, "runs_24h": 2, "tokens_5h": 42, "tokens_24h": 64},
            }


def test_recent_usage_does_not_recount_imported_callee_thread(tmp_path):
    with open_state(tmp_path / "state") as state:
        _delegated_usage(state, tmp_path, "callee-thread", [(3, 42, "settled"), (7, 10, "settled")])
        with state.write() as tx:
            _import_codex_usage(tx, "CALLEE-THREAD", [(USAGE_NOW, 700), (USAGE_NOW - timedelta(hours=8), 9)])
            _import_codex_usage(tx, "caller-thread", [(USAGE_NOW, 9)])
        with state.read() as db:
            assert modeb_recent_usage(db, now=USAGE_NOW) == {
                "codex": {"runs_5h": 2, "runs_24h": 2, "tokens_5h": 51, "tokens_24h": 61},
            }


PRIVATE = "fixture-private-account-data"
QUOTA_PAYLOAD = {
    "email": PRIVATE, "token": PRIVATE, "headers": {"authorization": PRIVATE},
    "rateLimits": {"primary": {"remainingPercent": 90}},
    "rateLimitsByLimitId": {
        "codex": {"primary": {"usedPercent": 85, "resetsAt": 1800000400, "token": PRIVATE},
                  "secondary": {"remainingPercent": 97.5, "resetsAt": 1800000200}, "planType": PRIVATE},
        PRIVATE: {"primary": {"remainingPercent": 0}},
    },
}
QUOTA_FIELDS = {
    "source": "codex_rate_limits_read", "primary_remaining_percent": 15,
    "secondary_remaining_percent": 97.5, "resets_at": 1800000200, "low_remaining": True,
}


def test_codex_quota_prefers_named_bucket_and_keeps_only_whitelisted_fields():
    quota = codex_catalog._quota_hint(QUOTA_PAYLOAD)
    assert datetime.fromisoformat(quota.pop("observed_at")).tzinfo == UTC
    assert quota == QUOTA_FIELDS


@pytest.mark.parametrize("window,remaining,reset,low", [
    ({"remainingPercent": 15.01}, 15.01, None, False),
    ({"remainingPercent": 0, "usedPercent": 0, "resetsAt": 1800000200}, 0, 1800000200, True),
    ({"usedPercent": 0, "resetsAt": PRIVATE}, 100, None, False),
    ({"usedPercent": 100, "resetsAt": True}, 0, None, True),
    ({"remainingPercent": False, "usedPercent": 84, "resetsAt": 10**20}, 16, None, False),
])
def test_codex_quota_legacy_shape_and_partial_windows(window, remaining, reset, low):
    quota = codex_catalog._quota_hint({
        "rateLimitsByLimitId": {"codex": {"primary": {"usedPercent": -1}}},
        "rateLimits": {"primary": None, "secondary": window, "planType": PRIVATE},
    })
    assert quota["primary_remaining_percent"] is None
    assert quota["secondary_remaining_percent"] == remaining
    assert quota["resets_at"] == reset and quota["low_remaining"] is low


@pytest.mark.parametrize("payload", [
    None, [], {}, {"rateLimits": []}, {"rateLimitsByLimitId": {"unrelated": {"primary": {"usedPercent": 90}}}},
    {"rateLimits": {"primary": {"remainingPercent": "10", "usedPercent": True}}},
    {"rateLimits": {"primary": {"remainingPercent": -1}, "secondary": {"usedPercent": 101}}},
    {"rateLimits": {"primary": {"usedPercent": float("nan")}, "secondary": {"usedPercent": float("inf")}}},
    {"rateLimits": {"primary": {"resetsAt": 1800000200}}},
])
def test_codex_quota_ignores_unrecognized_shapes(payload):
    assert codex_catalog._quota_hint(payload) is None


def _quota_peer(lab):
    path = lab.directory / "quota-codex"
    path.write_text(f"#!{sys.executable}\n" + dedent(f"""
        import json
        import os
        from pathlib import Path
        import sys

        if sys.argv[1:] == ["--version"]:
            print("fixture-quota-codex 1")
            raise SystemExit(0)
        root = Path.cwd().parent
        mode = (root / "quota-mode").read_text()
        with (root / "quota-methods").open("a", buffering=1) as methods:
            for line in sys.stdin:
                frame = json.loads(line)
                method = frame["method"]
                print(method, file=methods)
                if method == "initialized":
                    continue
                reply = {{"id": frame["id"]}}
                if method == "initialize":
                    assert "account/rateLimits/updated" in frame["params"]["capabilities"]["optOutNotificationMethods"]
                    reply["result"] = {{"userAgent": "quota-peer", "codexHome": os.environ["CODEX_HOME"]}}
                elif method == "model/list":
                    reply["result"] = {{"data": [{{"model": "fixture", "supportedReasoningEfforts": [
                        {{"reasoningEffort": "high"}},
                    ]}}], "nextCursor": None}}
                elif method == "account/rateLimits/read":
                    assert "params" not in frame
                    if mode == "timeout":
                        continue
                    if mode == "unsupported":
                        reply["error"] = {{"code": -32601, "message": {PRIVATE!r}}}
                    elif mode == "unrecognized":
                        reply["result"] = {{"email": {PRIVATE!r}}}
                    else:
                        print(json.dumps({{"method": "account/updated", "params": {{"token": {PRIVATE!r}}}}}),
                              flush=True)
                        reply["result"] = {QUOTA_PAYLOAD!r}
                else:
                    raise AssertionError("unexpected RPC")
                print(json.dumps(reply), flush=True)
    """), encoding="utf-8")
    path.chmod(0o700)
    return path


@pytest.mark.parametrize("mode", ("unsupported", "timeout", "unrecognized"))
def test_codex_catalog_retains_models_when_quota_is_unavailable(lab, mode, monkeypatch, capfd):
    binary = _quota_peer(lab)
    (lab.directory / "quota-mode").write_text(mode)
    monkeypatch.setattr(codex_catalog, "QUOTA_READ_SECONDS", 0.05)
    observed = codex_catalog.read_codex_catalog([str(binary), "app-server", "--listen", "stdio://"], str(lab.cwd), lab.env)
    assert observed.quota_hint is None and observed.catalog_status == "observed"
    assert observed.efforts("fixture") == ("high",)
    assert (lab.directory / "quota-methods").read_text().splitlines() == [
        "initialize", "initialized", "model/list", "account/rateLimits/read",
    ]
    assert PRIVATE not in repr(observed) + capfd.readouterr().err


def test_quota_read_uses_at_most_the_remaining_catalog_budget(monkeypatch):
    server = SimpleNamespace(transport=SimpleNamespace(write_timeout=2))
    monkeypatch.setattr(codex_catalog, "monotonic", lambda: 10)
    deadlines = []

    def request(server, ident, method, params, deadline):
        deadlines.append(deadline)
        assert method == "account/rateLimits/read" and server.transport.write_timeout == deadline - 10
        return {}

    monkeypatch.setattr(codex_catalog, "_request", request)
    for deadline in (10, 10.25, 14, 18):
        assert codex_catalog._read_quota(server, deadline) is None
    assert deadlines == [10.25, 14, 15]


def test_mcp_reads_usage_and_quota_without_launching_children(lab):
    binary = _quota_peer(lab)
    mode = lab.directory / "quota-mode"
    mode.write_text("observed")
    fixture_now = datetime.fromtimestamp(1800000000, UTC)
    with open_state(lab.root) as state:
        publish_policy(state, b"""
schema=1
[delegation]
max_active=1
deny=[{provider="dsh"}]
""", expected_revision=read_file(lab.root).revision, source="policy_edit")
        with state.write() as tx:
            _import_codex_usage(tx, "fixture", [(fixture_now - timedelta(minutes=1), 42)])

    env = _child_patch(lab, f"""
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
import sys
from time import monotonic
from chancery.api import info

def refuse_spawn(event, args):
    if event in ("subprocess.Popen", "os.posix_spawn", "os.fork", "os.system", "os.exec"):
        assert not (Path.cwd().parent / "block-probes").exists(), "unexpected child in a cached read"

def clock():
    offset = Path.cwd().parent / "quota-clock"
    return monotonic() + (int(offset.read_text()) if offset.exists() else 0)

sys.addaudithook(refuse_spawn)
info.monotonic = clock
info.QuotaService = partial(info.QuotaService, utc_clock=lambda: datetime.fromtimestamp({fixture_now.timestamp()}, UTC))
""")
    env["PYTHONPATH"] = os.pathsep.join((env["PYTHONPATH"], lab.env["PYTHONPATH"]))
    mcp = lab.serve("--codex-binary", binary, client_name="claude-code", env=env)
    guard = lab.directory / "block-probes"
    methods = lab.directory / "quota-methods"
    agents = {"section": "agents", "provider": "codex"}
    policy = {"section": "policy", "provider": "codex"}
    guard.touch()
    before = mcp.call("list_delegates")
    [row] = [row for row in before["rows"] if row["provider"] == "codex"]
    assert "posture" not in row
    assert row["recent_usage"] == {"runs_5h": 1, "runs_24h": 1, "tokens_5h": 42, "tokens_24h": 42}
    assert "quota_hint" not in before and not methods.exists()
    assert "quota_hint" not in mcp.call("info", **agents, refresh=False)
    summary = mcp.call("info", **policy, view="summary")
    full = mcp.call("info", **policy, view="full")
    default = mcp.call("info", **policy)
    assert default == full
    assert default["recent_usage"] == full["recent_usage"] == summary["recent_usage"] == {"codex": row["recent_usage"]}
    assert "posture" not in summary["delegation"] and "posture" not in full["delegation"]
    assert "routes" not in summary and "routes" in full and not methods.exists()

    guard.unlink()
    refreshed = mcp.call("info", **agents, refresh=True)
    hint = refreshed["quota_hint"]
    assert {key: value for key, value in hint.items() if key != "observed_at"} == QUOTA_FIELDS | {"stale": False}
    assert mcp.call("info", **agents, refresh=True)["quota_hint"] == hint
    assert methods.read_text().splitlines().count("model/list") == 2
    assert methods.read_text().splitlines().count("account/rateLimits/read") == 1

    guard.touch()
    saved_methods = methods.read_bytes()
    assert mcp.call("list_delegates")["quota_hint"] == hint
    assert mcp.call("info", **agents, refresh=False)["quota_hint"] == hint
    assert mcp.call("info", **policy, view="summary")["quota_hint"] == hint
    (lab.directory / "quota-clock").write_text("301")
    expired = hint | {"stale": True}
    assert mcp.call("list_delegates")["quota_hint"] == expired
    assert mcp.call("info", **agents, refresh=False)["quota_hint"] == expired
    assert methods.read_bytes() == saved_methods

    guard.unlink()
    mode.write_text("unsupported")
    after_failure = mcp.call("info", **agents, refresh=True)
    assert after_failure["quota_hint"] == expired
    assert after_failure["catalogs"]["codex"]["status"] == "observed"
    assert methods.read_text().splitlines().count("account/rateLimits/read") == 2

    with open_state(lab.root) as state:
        key = AdmissionKey("kimi", "dispatch", "held-slot", fingerprint("held-slot"), 1)
        state.admission_store.reserve(ReserveRequest(key, str(lab.workspace), "project", "fixture prompt"))
    guard.touch()
    saved_methods = methods.read_bytes()
    saturated = mcp.call("list_delegates")
    excluded = {item["provider"]: item for item in saturated["excluded"]}
    assert excluded["codex"]["reason"] == "capacity_reached"
    assert "posture" not in excluded["codex"]
    assert excluded["codex"]["recent_usage"] == row["recent_usage"]
    assert "posture" not in excluded["dsh"]
    assert saturated["quota_hint"] == expired and methods.read_bytes() == saved_methods
    assert PRIVATE not in dumps([refreshed, after_failure, mcp.call("info", section="calls")])
    assert mcp.close() == 0
    for file in (*lab.root.rglob("*"), *lab.directory.glob("mcp-*.stderr")):
        if file.is_file():
            assert PRIVATE.encode() not in file.read_bytes()
