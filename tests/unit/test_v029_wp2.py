"""Capacity posture, recent local usage and Codex's read-only quota hint."""

from contextlib import closing
from datetime import UTC, datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import sys
from textwrap import dedent
from types import SimpleNamespace

import pytest

from chancery.agents import codex_catalog
from chancery.common import dumps
from chancery.policy.config import IGNORED_AGY, InvalidPolicy, Posture, parse_policy
from chancery.policy.presentation import policy_report
from chancery.state import State
from chancery.state.codex_records import insert_record
from chancery.state.policy_file import write_policy
from chancery.usage.recent import recent_provider_usage
from chancery.usage.source import at_time
from tests.contract.test_hosts import _child_patch
from tests.unit.test_v028_task_reads import seed


@pytest.fixture(name="lab")
def _lab_with_checkout_source(lab):
    # A borrowed interpreter may have a different checkout installed.
    lab.env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    return lab


def test_posture_is_optional_and_filters_disabled_agy():
    assert parse_policy(b"schema=1").posture == {}
    policy = b"""
schema=1
[delegation.posture]
codex = {tier="workhorse", note="Main pool"}
kimi = {tier="conserve"}
dsh = {tier="balanced"}
agy = {tier="balanced"}
"""
    assert parse_policy(policy).posture == {
        "codex": Posture("workhorse", "Main pool"), "kimi": Posture("conserve"),
        "dsh": Posture("balanced"), "agy": Posture("balanced"),
    }
    without_agy = parse_policy(policy.replace(b'agy = {tier="balanced"}', b'agy = 0'), include_agy=False)
    assert set(without_agy.posture) == {"codex", "kimi", "dsh"}
    assert without_agy.diagnostics == (IGNORED_AGY,)


@pytest.mark.parametrize("provider,fields,diagnostic", [
    ("codex", 'tier="heavy"', "delegation.posture.codex.tier"),
    ("codex", 'note="missing tier"', "delegation.posture.codex.tier"),
    ("codex", 'tier=["balanced"]', "delegation.posture.codex.tier"),
    ("kimi", 'tier="balanced"\nnote="  "', "delegation.posture.kimi.note"),
    ("dsh", 'tier="conserve"\nnote=3', "delegation.posture.dsh.note"),
    ("agy", 'tier="balanced"\nunknown=true', "delegation.posture.agy"),
    ("claude", 'tier="conserve"', "delegation.posture contains an unknown field"),
])
def test_posture_rejects_invalid_entries(provider, fields, diagnostic):
    with pytest.raises(InvalidPolicy) as error:
        parse_policy(f"schema=1\n[delegation.posture.{provider}]\n{fields}\n".encode())
    assert diagnostic in str(error.value)


def test_posture_note_is_bounded_and_safe_after_json_round_trip():
    prefix = '"<&>\x60\n\u202e'
    note = prefix + "x" * 200
    secret = "y" * 170 + " token=fixture-private"
    document = parse_policy(f"""schema=1
[delegation.posture]
codex = {{tier="workhorse", note={json.dumps(note)}}}
kimi = {{tier="conserve", note={json.dumps(secret)}}}
dsh = {{tier="balanced"}}
""".encode())
    snapshot = SimpleNamespace(document=document, revision="fixture", changed_at="time", source="test")
    for view in ("summary", "full"):
        posture = json.loads(dumps(policy_report(snapshot, view=view)))["delegation"]["posture"]
        assert posture == {
            "codex": {"tier": "workhorse", "note": (
                r"\u0022\u003c\u0026\u003e\u0060\u000a\u202e" + "x" * (160 - len(prefix)) + "…"
            )},
            "kimi": {"tier": "conserve", "note": "[redacted]"},
            "dsh": {"tier": "balanced"},
        }
        assert '"' not in posture["codex"]["note"]


def test_posture_cli_previews_and_applies_without_disturbing_other_policy(lab):
    initial = b"""schema=1
delegation={max_active=3,posture={kimi={tier="conserve"}}} # retain this comment
"""
    with closing(State(lab.root)):
        write_policy(lab.root, initial)
    path = lab.root / "policy.toml"
    command = ("policy", "posture", "--state-dir", lab.root, "codex")
    show = ("policy", "show", "--state-dir", lab.root)
    current = lab.cli(*show)
    assert current.returncode == 0, current.stderr
    assert json.loads(current.stdout)["delegation"]["posture"] == {"kimi": {"tier": "conserve"}}

    note = "token=fixture-private"
    preview = lab.cli(*command, "workhorse", "--note", note)
    assert preview.returncode == 0, preview.stderr
    assert "--- policy.toml (current)" in preview.stdout and '+tier = "workhorse"' in preview.stdout
    assert '+note = "[redacted]"' in preview.stdout and note not in preview.stdout
    assert path.read_bytes() == initial
    assert lab.cli(*show).stdout == current.stdout

    applied = lab.cli(*command, "workhorse", "--note", note, "--apply")
    assert applied.returncode == 0, applied.stderr
    report = json.loads(applied.stdout)
    assert report["source"] == "policy_edit"
    assert report["revision"] != json.loads(current.stdout)["revision"]
    assert report["delegation"]["posture"]["codex"] == {"tier": "workhorse", "note": "[redacted]"}
    assert parse_policy(path.read_bytes()).posture["codex"] == Posture("workhorse", note)
    assert b"# retain this comment" in path.read_bytes()
    assert lab.cli(*show).stdout == applied.stdout

    invalid = lab.cli(*command, "balanced", "--note", " ", "--apply")
    assert invalid.returncode == 1 and "nonempty string" in invalid.stderr
    assert lab.cli(*command, "clear", "--note", "unused").returncode == 1
    assert lab.cli(*command, "unsupported").returncode == 2
    assert lab.cli(*show).stdout == applied.stdout

    update = lab.cli(*command, "balanced", "--apply")
    assert update.returncode == 0, update.stderr
    assert parse_policy(path.read_bytes()).posture["codex"] == Posture("balanced", note)
    update = lab.cli(*command, "balanced", "--note", 'Main "fallback"<&', "--apply")
    assert update.returncode == 0, update.stderr
    assert json.loads(update.stdout)["delegation"]["posture"]["codex"]["note"] == r"Main \u0022fallback\u0022\u003c\u0026"
    unchanged = lab.cli(*command, "balanced", "--apply")
    assert unchanged.returncode == 0 and unchanged.stdout == update.stdout
    clear_preview = lab.cli(*command, "clear")
    assert clear_preview.returncode == 0 and "-[delegation.posture.codex]" in clear_preview.stdout
    assert lab.cli(*show).stdout == update.stdout

    cleared = lab.cli(*command, "clear", "--apply")
    assert cleared.returncode == 0, cleared.stderr
    cleared_policy = json.loads(cleared.stdout)
    assert cleared_policy["delegation"]["posture"] == {"kimi": {"tier": "conserve"}}
    assert cleared_policy["delegation"]["max_active"] == 3
    assert lab.cli(*show).stdout == cleared.stdout


def test_recent_usage_windows_count_operations_and_known_tokens(tmp_path):
    now = datetime(2026, 1, 2, 12, tzinfo=UTC)
    with closing(sqlite3.connect(":memory:")) as empty:
        assert recent_provider_usage(empty, now=now) == {}
    with closing(State(tmp_path / "state")) as state:
        with state.read() as db:
            assert recent_provider_usage(db, now=now) == {}
        # Seed the ledger directly to isolate aggregation from native attribution.
        with closing(sqlite3.connect(state.db_path)) as db, db:
            samples = [
                ("codex", 0, "recent", 100, "settled"),
                ("codex", 5, "recent", 20, "partial"),
                ("codex", 6, "older", 200, "settled"),
                ("codex", 24, None, 30, "settled"),
                ("codex", 2, "recent", 900, "conflict"),
                ("codex", 3, None, 900, "settled"),
                ("codex", -1, "future", 900, "settled"),
                ("codex", None, "undated", 900, "settled"),
                ("kimi", 4, "missing-count", None, "partial"),
                ("kimi", 8, "known-count", 40, "settled"),
                ("dsh", 25, "expired", 900, "settled"),
            ]
            db.executemany("""INSERT INTO usage_record(
                source_id,native_unit_key,provider,task_id,operation_id,turn_id,native_turn_json,
                native_at,time_basis,billing_dimensions_json,raw_counts_json,token_parts_json,state,reason_json
            ) VALUES(1,?,?,?,?,?,?,?,'native','{}','{}',?,?,'[]')""", [
                (str(i), provider, "task" if op else None, op, op, dumps(op) if op else None,
                 at_time(now - timedelta(hours=hours)) if hours is not None else None,
                 dumps({"total_tokens": tokens}), status)
                for i, (provider, hours, op, tokens, status) in enumerate(samples)
            ])
            db.execute("INSERT INTO usage_scope_record VALUES ('import',4,'selected')")
            db.execute("INSERT INTO usage_scope_record VALUES ('baseline',6,'baseline')")
        with state.read() as db:
            statements = []
            db.set_trace_callback(statements.append)
            try:
                assert recent_provider_usage(db, now=now) == {
                    "codex": {"runs_5h": 1, "runs_24h": 3, "tokens_5h": 120, "tokens_24h": 350},
                    "kimi": {"runs_5h": 1, "runs_24h": 2, "tokens_5h": 0, "tokens_24h": 40},
                }
            finally:
                db.set_trace_callback(None)
            [query] = statements
            plan = db.execute("EXPLAIN QUERY PLAN " + query)
            assert any("SEARCH r USING INDEX usage_by_time (native_at>? AND native_at<?)" in row[3] for row in plan)


USAGE_NOW = datetime(2026, 1, 2, 12, tzinfo=UTC)


def _delegated_codex_usage(db, thread, snapshots):
    task, operation = seed(db, thread, "codex", state="completed", capacity="released")
    connection, turn = f"connection-{thread}", f"turn-{thread}"
    db.execute("INSERT INTO codex_connection VALUES(?,?,1,?)", (connection, task, at_time(USAGE_NOW)))

    def record(index, hours, turn_id=None):
        scope = (task, operation, turn_id, connection, 1, None, None)
        stamp = at_time(USAGE_NOW - timedelta(hours=hours))
        body = dumps({"fixture": index}).encode()
        digest = sha256(body).hexdigest()
        return insert_record(db, scope, "native_event", "native_record", stamp, body, len(body), digest, digest)

    db.execute("INSERT INTO codex_callee_thread VALUES(?,?,?)", (thread, task, record("binding", 27)))
    db.execute("""INSERT INTO codex_task_turn(turn_id,task_id,operation_id,thread_id,native_turn_id,
        client_user_message_id,connection_id,session_prompt_seq,native_binding_json,outcome_json,answer_characters,
        answer_sha256) VALUES(?,?,?,?,'native-turn',?,?,1,'{}','{}',0,'fixture')""",
               (turn, task, operation, thread, f"message-{thread}", connection))
    for index, (hours, tokens) in enumerate(snapshots):
        parts = {} if tokens is None else {"total_tokens": tokens}
        db.execute("INSERT INTO codex_usage_snapshot VALUES(?,?,?,?,?)",
                   (record(index, hours, turn), turn, str(index), dumps(parts), "[]"))


def _import_codex_usage(db, session, samples):
    (source,) = db.execute("""INSERT INTO usage_stream(source_kind,provider,native_scope)
        VALUES('codex-rollout','codex',?) RETURNING source_id""", (dumps([session]),)).fetchone()
    db.execute("INSERT INTO usage_scope VALUES(?,?,NULL,NULL,NULL,'{}','complete','[]')", (session, source))
    for index, (at, tokens) in enumerate(samples):
        (usage,) = db.execute("""INSERT INTO usage_record(source_id,native_unit_key,provider,native_at,time_basis,
            billing_dimensions_json,raw_counts_json,token_parts_json,state,reason_json)
            VALUES(?,?,'codex',?,'token_count','{}','{}',?,'settled','[]') RETURNING usage_id""",
            (source, dumps([index]), at_time(at), dumps({"total_tokens": tokens}))).fetchone()
        db.execute("INSERT INTO usage_scope_record VALUES(?,?,'selected')", (session, usage))


def test_recent_usage_includes_app_server_snapshots_without_a_rollout(tmp_path):
    with closing(State(tmp_path / "state")) as state:
        with state.write() as db:
            _delegated_codex_usage(db, "first-thread", [(2, 13), (4, 17), (6, 7), (25, 800), (-1, 900), (3, True)])
            _delegated_codex_usage(db, "second-thread", [(24, 11), (8, -2)])
            _delegated_codex_usage(db, "unknown-usage", [(1, None)])
        with state.read() as db:
            assert db.execute("SELECT COUNT(*) FROM usage_record").fetchone()[0] == 0
            assert recent_provider_usage(db, now=USAGE_NOW) == {
                "codex": {"runs_5h": 2, "runs_24h": 3, "tokens_5h": 30, "tokens_24h": 48},
            }


def test_recent_usage_counts_each_imported_rollout_session_once(tmp_path):
    with closing(State(tmp_path / "state")) as state:
        with state.write() as db:
            _import_codex_usage(db, "caller", [(USAGE_NOW - timedelta(hours=hours), tokens)
                                               for hours, tokens in ((1, 12), (2, 30), (6, 8))])
            _import_codex_usage(db, "other-caller", [(USAGE_NOW - timedelta(hours=10), 14)])
        with state.read() as db:
            assert recent_provider_usage(db, now=USAGE_NOW) == {
                "codex": {"runs_5h": 1, "runs_24h": 2, "tokens_5h": 42, "tokens_24h": 64},
            }


def test_recent_usage_does_not_recount_imported_callee_thread(tmp_path):
    with closing(State(tmp_path / "state")) as state:
        with state.write() as db:
            _delegated_codex_usage(db, "callee-thread", [(3, 42), (7, 10)])
            _import_codex_usage(db, "CALLEE-THREAD", [(USAGE_NOW, 700), (USAGE_NOW - timedelta(hours=8), 9)])
            _import_codex_usage(db, "caller-thread", [(USAGE_NOW, 9)])
        with state.read() as db:
            assert recent_provider_usage(db, now=USAGE_NOW) == {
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
    for deadline in (10, 10.25, 14):
        assert codex_catalog._read_quota(server, deadline) is None
    assert deadlines == [10.25, 11.5]


def test_mcp_reads_posture_usage_and_quota_without_launching_children(lab):
    binary = _quota_peer(lab)
    mode = lab.directory / "quota-mode"
    mode.write_text("observed")
    fixture_now = datetime.fromtimestamp(1800000000, UTC)
    with closing(State(lab.root)) as state:
        write_policy(lab.root, b"""
schema=1
[delegation]
max_active=1
deny=[{provider="dsh"}]
[delegation.posture.codex]
tier="workhorse"
note="Main pool"
[delegation.posture.dsh]
tier="balanced"
""")
        with state.write() as db:
            _import_codex_usage(db, "fixture", [(fixture_now - timedelta(minutes=1), 42)])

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
    assert row["posture"] == {"tier": "workhorse", "note": "Main pool"}
    assert row["recent_usage"] == {"runs_5h": 1, "runs_24h": 1, "tokens_5h": 42, "tokens_24h": 42}
    assert "quota_hint" not in before and not methods.exists()
    assert "quota_hint" not in mcp.call("info", **agents, refresh=False)
    summary = mcp.call("info", **policy, view="summary")
    full = mcp.call("info", **policy, view="full")
    default = mcp.call("info", **policy)
    assert default == full
    assert default["recent_usage"] == full["recent_usage"] == summary["recent_usage"] == {"codex": row["recent_usage"]}
    assert summary["delegation"]["posture"] == full["delegation"]["posture"] == {"codex": row["posture"]}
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

    with closing(State(lab.root)) as state, state.write() as db:
        seed(db, "held-slot")
    guard.touch()
    saved_methods = methods.read_bytes()
    saturated = mcp.call("list_delegates")
    excluded = {item["provider"]: item for item in saturated["excluded"]}
    assert excluded["codex"]["reason"] == "capacity_reached"
    assert excluded["codex"]["posture"] == row["posture"]
    assert excluded["codex"]["recent_usage"] == row["recent_usage"]
    assert "posture" not in excluded["dsh"]
    assert saturated["quota_hint"] == expired and methods.read_bytes() == saved_methods
    assert PRIVATE not in dumps([refreshed, after_failure, mcp.call("info", section="calls")])
    assert mcp.close() == 0
    for file in (*lab.root.rglob("*"), *lab.directory.glob("mcp-*.stderr")):
        if file.is_file():
            assert PRIVATE.encode() not in file.read_bytes()
