"""Temporary rules affect fresh admissions only, including across MCP connections."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
import json

import pytest

from chancery.policy.store import publish_policy, read_file
from chancery.state.generation import open_state
from peers.control import startup_steps
from tests.contract.mcp_cases import chunk, eventually, native_result, prompt, refused
from tests.contract.test_modeb_surface_parity import _plan_native
from tests.contract.test_policy_impact import _impact, _kimi, _manifest


def _json(lab, *args, root=None):
    done = lab.cli(*args, "--state-dir", root or lab.root, "--json")
    assert done.returncode == 0, (done.stdout, done.stderr)
    return json.loads(done.stdout)


def _override(lab, *args, root=None):
    return _json(lab, "policy", "override", *args, root=root)


def _add(lab, kind, provider, *options):
    report = _override(lab, "add", kind, provider, *options, "--duration", "1h", "--apply")
    assert report["applied"] and report["override"]["status"] == "active"
    return report["override"]["id"]


def _revoke(lab, key):
    record = _override(lab, "revoke", key, "--apply")
    assert record["applied"] and record["override"]["status"] == "revoked"


def _list(lab, *, root=None):
    return _override(lab, "list", root=root)["overrides"]


def _publish(lab, data):
    with open_state(lab.root) as state:
        publish_policy(state, data, expected_revision=read_file(lab.root).revision, source="policy_edit")


def test_in_flight_steer_and_pending_approval_survive_dispatch_and_followup_deny(default_lab):
    lab = default_lab
    _plan_native(lab)
    mcp = lab.serve(client_name="claude-code")
    first = mcp.dispatch("codex", instruction="Read fixture")
    task = first["task_id"]
    lab.peers.wait_gate("codex", "steer")
    block = _add(lab, "deny", "codex")
    refused(mcp.dispatch("codex", key="new"), "delegation_denied")
    replay = mcp.dispatch("codex", instruction="Read fixture")
    assert replay["replayed"] and replay["operation_id"] == first["operation_id"]
    lab.peers.release("codex", "steer")
    steer = mcp.call("steer", task_id=task, instruction="Check the fixture", request_key="parity-steer")
    assert steer["state"] == "accepted", steer
    pending = eventually(lambda: mcp.call("status", task_id=task), lambda row: row["pending_requests"])
    permission, = pending["pending_requests"]
    _revoke(lab, block)
    block = _add(lab, "deny", "codex")
    listed = mcp.call("list_delegates")
    assert listed["active_overrides"][0]["id"] == block
    assert any(r["provider"] == "codex" and r["reason"] == "denied_by_policy" for r in listed["excluded"])
    assert mcp.call("info", section="policy")["active_overrides"][0]["id"] == block
    agents = mcp.call("info", section="agents", provider="codex", refresh=False)
    assert agents["active_overrides"][0]["id"] == block
    control = _json(lab, "control")
    assert control["waiting_for_approval"] == 1
    assert control["tasks"][0]["attention"] == "waiting_for_approval"
    assert control["tasks"][0]["slot_state"] == "interaction_wait"
    assert control["slots"]["active"] == 0 and control["slots"]["open"] == control["slots"]["waiting"] == 1
    assert control["slots"]["providers"]["codex"]["waiting"] == 1
    assert control["slots"]["active"] == agents["concurrency"]["active"]
    assert control["policy"]["active_overrides"][0]["id"] == block
    impact = _impact(lab, "--policy-file", lab.root / "policy.toml")
    assert impact["counts"]["already_blocked"] == 1
    assert impact["operations"][0]["after"]["status"] == "delegation_denied"
    assert impact["active_overrides"][0]["id"] == block
    approval = mcp.call("respond", task_id=task, request_id=permission["request_id"], option_id="accept",
                        review_sha256=permission["review_sha256"],
                        source_snapshot_sha256=permission["source_snapshot_sha256"])
    assert approval["write_status"] == "written"
    head = mcp.call("wait", task_id=task, seconds=5)
    assert head["final"] and head["business_outcome"] == "succeeded"
    followup = {"task_id": task, "instruction": "Read next fixture", "request_key": "parity-followup"}
    refused(mcp.call("followup", **followup), "delegation_denied")
    _revoke(lab, block)
    second = mcp.call("followup", **followup)
    assert second["status"] == "accepted"
    assert mcp.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    _add(lab, "deny", "codex")
    assert mcp.call("followup", **followup)["replayed"]
    assert mcp.close() == 0


def test_expiry_boundary_without_reconnect_or_policy_rewrite(default_lab):
    lab = default_lab
    clock = lab.directory / "time"
    clock.mkdir()
    stamp = clock / "now"
    stamp.write_text("1")
    (clock / "sitecustomize.py").write_text(
        "from pathlib import Path\nfrom chancery.policy import overrides\n"
        "overrides.clock_us = lambda: int((Path(__file__).parent / 'now').read_text())\n")
    mcp = lab.serve(env={"PYTHONPATH": str(clock)})
    until = datetime.now(UTC) + timedelta(hours=1)
    report = _override(lab, "add", "deny", "kimi", "--until", until.isoformat(), "--apply")
    expiry = (until - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)
    stamp.write_text(str(expiry - 1))
    rule, = mcp.call("info", section="policy")["active_overrides"]
    assert rule["remaining_seconds"] == 1
    refused(mcp.dispatch("kimi"), "delegation_denied")
    stamp.write_text(str(expiry))
    assert "active_overrides" not in mcp.call("info", section="policy")
    assert mcp.call("info", section="policy")["revision"] == report["revision"]
    _kimi(lab, 1)
    admitted = mcp.dispatch("kimi")
    assert admitted["status"] == "accepted"
    assert mcp.call("wait", task_id=admitted["task_id"], seconds=5)["business_outcome"] == "succeeded"
    assert mcp.close() == 0


def test_cap_including_burst_across_republication_and_legacy_posture_compat(default_lab):
    lab = default_lab
    _publish(lab, b'''schema=1
[delegation.concurrency]
max_open=8
[delegation.concurrency.providers.kimi]
max_active=3
first_session_burst=2
[delegation.posture.kimi]
tier="workhorse"
''')
    # Seed a legacy stored posture override directly in SQLite to verify read/revoke compatibility.
    now_us = int(datetime.now(UTC).timestamp() * 1_000_000)
    legacy_id = "f" * 32
    with open_state(lab.root) as state, state.write(notify=False) as tx:
        tx.put_meta("policy", f"override/{legacy_id}", {
            "v": 1, "kind": "posture", "provider": "kimi", "tier": "conserve",
            "created_us": now_us - 60_000_000, "expires_us": now_us + 3_600_000_000,
        })
    mcp = lab.serve()
    ceiling = _add(lab, "concurrency_cap", "kimi", "--max-active", "1")
    delegates = mcp.call("list_delegates")
    row = next(r for r in delegates["rows"] if r["provider"] == "kimi")
    assert "posture" not in row
    assert delegates["concurrency"]["providers"]["kimi"]["burst"] == 0
    assert any(r["id"] == legacy_id and r["kind"] == "posture" for r in _list(lab))
    _revoke(lab, legacy_id)
    original = (lab.root / "policy.toml").read_bytes()
    lab.peers.plan("kimi", [
        *startup_steps("kimi", lab.workspace, session_id="pool"), prompt("pool", "work"),
        {"gate": "busy"}, chunk("kimi", "pool", "done"), native_result("work", stopReason="end_turn"),
    ])
    task = mcp.dispatch("kimi")["task_id"]
    lab.peers.wait_gate("kimi", "busy")
    status = _json(lab, "control")
    assert status["slots"]["providers"]["kimi"]["active"] == 1
    assert "posture" not in status["policy"]["delegation"]
    refused(mcp.dispatch("kimi", key="above"), "capacity_reached")
    _publish(lab, original.replace(b"max_active=3", b"max_active=0").replace(b"burst=2", b"burst=0"))
    assert mcp.call("info", section="policy")["concurrency"]["providers"]["kimi"]["limit"] == 0
    _revoke(lab, ceiling)
    refused(mcp.dispatch("kimi", key="above"), "capacity_reached")
    lab.peers.release("kimi", "busy")
    assert mcp.call("wait", task_id=task, seconds=5)["business_outcome"] == "succeeded"
    assert mcp.close() == 0


def test_dry_runs_history_and_backups_do_not_change_policy_or_layout(default_lab):
    lab = default_lab
    _publish(lab, b'schema=1\n[delegation]\ndeny=["dsh"]\n')
    original = (lab.root / "policy.toml").read_bytes()
    before = _manifest(lab.root)
    preview = _override(lab, "add", "deny", "kimi", "--model", "a/b", "--effort", "high", "--duration", "2d")
    assert preview["applied"] is False and _list(lab) == [] and before == _manifest(lab.root)
    assert preview["override"]["status"] == "would_add" and "id" not in preview["override"]
    key = _add(lab, "deny", "kimi", "--model", "a/b", "--effort", "high")
    extra = _add(lab, "deny", "codex")
    _revoke(lab, extra)
    cap = _add(lab, "concurrency_cap", "agy", "--max-active", "0")
    before = _manifest(lab.root)
    assert not _override(lab, "revoke", key)["applied"]
    repeal = _override(lab, "revoke", key)["override"]
    assert repeal["status"] == "would_revoke" and "revoked_at" not in repeal
    assert {r["id"] for r in _list(lab)} == {key, cap} and _manifest(lab.root) == before
    assert {path.name for path in lab.root.iterdir()} == {"locks", "store", "policy.toml"}
    assert (lab.root / "policy.toml").read_bytes() == original

    def document(*args):
        result = lab.cli("state", *args)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)

    def history(root):
        records = _override(lab, "list", "--all", root=root)["overrides"]
        return [{k: v for k, v in r.items() if k != "remaining_seconds"} for r in records]

    expected = history(lab.root)
    assert len(expected) == 3 and sum(r["status"] == "revoked" for r in expected) == 1
    backup = document("backup", "--state-dir", lab.root)["backup"]
    assert document("verify", "--backup", backup)["orchestration"]["status"] == "verified"
    restored = lab.directory / "recovered"
    assert document("restore", "--state-dir", restored, "--backup", backup)["status"] == "restored"
    assert history(restored) == expected and (restored / "policy.toml").read_bytes() == original
    assert document("compact", "--state-dir", restored)["status"] == "compacted"
    assert history(restored) == expected
    service = lab.serve(root=restored)
    refused(service.dispatch("dsh"), "delegation_denied")
    refused(service.dispatch("kimi"), "delegation_unresolved")
    refused(service.dispatch("kimi", key="qualified", model="a/b", reasoning_effort="high"), "delegation_denied")
    refused(service.dispatch("agy"), "capacity_reached")
    assert service.close() == 0


def test_concurrent_writers_serialize_tightening_and_two_live_connections_observe_it(default_lab):
    lab = default_lab
    _publish(lab, b'schema=1\n[delegation]\nmax_active=3\n')
    a, b = lab.serve(), lab.serve()
    clients = (a, b)
    assert all("active_overrides" not in c.call("info", section="policy") for c in clients)

    def publish(value):
        return lab.cli("policy", "--state-dir", lab.root, "override", "add", "concurrency_cap", "kimi",
                       "--duration", "1h", "--max-active", value, "--apply", "--json")

    with ThreadPoolExecutor(max_workers=2) as workers:
        zero, one = workers.map(publish, ("0", "1"))
    assert zero.returncode == 0, zero.stderr
    strictest = json.loads(zero.stdout)["override"]["id"]
    if one.returncode:
        assert "cannot exceed the current limit" in one.stderr
    ids = {row["id"] for row in _list(lab)}
    assert ids == ({strictest} if one.returncode else {strictest, json.loads(one.stdout)["override"]["id"]})
    for client in clients:
        view = client.call("info", section="policy")
        assert {r["id"] for r in view["active_overrides"]} == ids
        assert view["concurrency"]["providers"]["kimi"]["limit"] == 0
        refused(client.dispatch("kimi"), "capacity_reached")

    def revoke(_):
        return lab.cli("policy", "override", "revoke", strictest, "--state-dir", lab.root, "--apply")

    with ThreadPoolExecutor(max_workers=2) as workers:
        outcomes = list(workers.map(revoke, range(2)))
    assert sum(r.returncode == 0 for r in outcomes) == 1
    assert "Only active rules" in next(r.stderr for r in outcomes if r.returncode)
    for client in clients:
        remaining = client.call("info", section="policy").get("active_overrides", ())
        assert {r["id"] for r in remaining} == ids - {strictest}
        assert client.close() == 0


@pytest.mark.parametrize("args", [
    ("deny", "kimi", "--tier", "conserve"), ("deny", "codex", "--model", " "),
    ("deny", "agy", "--max-active", "1"), ("deny", "dsh", "--service-tier", "fast"),
    ("posture", "codex", "--tier", "conserve"),
    ("concurrency_cap", "kimi", "--max-active", "3"), ("concurrency_cap", "dsh", "--max-active", "-1"),
    ("concurrency_cap", "dsh"), ("allow", "dsh"), ("permissions", "dsh"),
])
def test_invalid_or_weakening_override_refused(default_lab, args):
    lab = default_lab
    _publish(lab, b"schema=1\n[delegation]\nmax_active=2\n")
    done = lab.cli("policy", "override", "add", *args, "--state-dir", lab.root, "--duration", "1h", "--apply")
    assert done.returncode and "Traceback" not in done.stderr
    assert _list(lab) == []


def test_invalid_interval(default_lab):
    lab = default_lab
    _publish(lab, b"schema=1\n")
    command = ("policy", "--state-dir", lab.root, "override", "add", "deny", "kimi")
    for options in ((), ("--duration", "0s"), ("--duration", "1Y"), ("--duration", "999999999999d"),
                    ("--until", "2020-01-01T00:00:00Z"), ("--until", "2080-01-01T01:00:00"),
                    ("--until", "2050-01-01T01:00:00Z", "--duration", "1d")):
        done = lab.cli(*command, *options, "--apply")
        assert done.returncode and "Traceback" not in done.stderr
    assert _list(lab) == []


def test_tighter_overrides_never_revive_an_earlier_or_permanent_deny(default_lab):
    lab = default_lab
    _publish(lab, b'schema=1\n[delegation]\ndeny=["dsh"]\n')
    a = _add(lab, "deny", "dsh")
    b = _add(lab, "deny", "dsh")
    _revoke(lab, a)
    assert [item["id"] for item in _list(lab)] == [b]
    _revoke(lab, b)
    assert _list(lab) == []
    mcp = lab.serve()
    refused(mcp.dispatch("dsh"), "delegation_denied")
    cap = _add(lab, "concurrency_cap", "kimi", "--max-active", "0")
    refused(mcp.dispatch("kimi"), "capacity_reached")
    assert mcp.call("info", section="policy")["concurrency"]["max_open"] is None
    _revoke(lab, cap)
    _kimi(lab, 1)
    accepted = mcp.dispatch("kimi")
    assert accepted["status"] == "accepted"
    assert mcp.call("wait", task_id=accepted["task_id"], seconds=5)["business_outcome"] == "succeeded"
    assert mcp.close() == 0


@pytest.mark.parametrize("override_first", [True, False])
def test_offset_until_and_permanent_policy_publish_in_both_lease_orders(default_lab, override_first):
    lab = default_lab
    _publish(lab, b'schema=1\n[delegation.concurrency]\nmax_open=4\n[delegation.concurrency.providers.kimi]\nmax_active=3\n')
    initial = read_file(lab.root).revision
    until = "2080-01-01T00:15:27.123456+05:45"
    expires = "2079-12-31T18:30:27.123456Z"
    cap = ("override", "add", "concurrency_cap", "kimi", "--max-active", "2", "--until", until)
    assert _override(lab, *cap[1:])["override"]["expires_at"] == expires
    permanent = ("concurrency", "--provider", "kimi", "--max-active", "1")
    gate = lab.directory / "contention"
    gate.mkdir()
    # Pause only after the real lease grant, before the publication lock or SQLite write.
    # Release it on evidence of an unsuccessful acquisition by the other CLI process.
    (gate / "sitecustomize.py").write_text("""
from pathlib import Path
from time import monotonic, sleep
from chancery.state.modeb_locks import LeaseRegistry

root = Path(__file__).parent
acquire = LeaseRegistry.try_acquire

def observed(self, kind, key, **kw):
    lease = acquire(self, kind, key, **kw)
    if kind == "policy":
        if lease is None:
            (root / "contended").touch()
        elif not (root / "granted").exists():
            (root / "granted").touch()
            deadline = monotonic() + 10
            while not (root / "contended").exists():
                assert monotonic() < deadline
                sleep(0.01)
    return lease

LeaseRegistry.try_acquire = observed
""")

    def apply(args):
        return lab.cli("policy", *args, "--state-dir", lab.root, "--apply", "--json", env={"PYTHONPATH": str(gate)})

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(apply, cap if override_first else permanent)
        eventually((gate / "granted").exists, bool)
        second = pool.submit(apply, permanent if override_first else cap)
        added, changed = (first.result(), second.result()) if override_first else (second.result(), first.result())
    assert (gate / "contended").exists()
    assert changed.returncode == 0, changed.stderr
    revision = json.loads(changed.stdout)["revision"]
    assert revision == read_file(lab.root).revision != initial
    if override_first:
        assert added.returncode == 0, added.stderr
        report = json.loads(added.stdout)
        assert report["revision"] == initial
        active, = _list(lab)
        assert active["id"] == report["override"]["id"] and active["expires_at"] == expires
    else:
        assert added.returncode == 1 and "cannot exceed the current limit" in added.stderr
        assert _list(lab) == []
    view = _json(lab, "control")["policy"]
    assert view["revision"] == revision
    assert view["delegation"]["concurrency"]["providers"]["kimi"]["max_active"] == 1


def test_origin_deny_across_harnesses_and_legacy_rules(default_lab):
    lab = default_lab
    _publish(lab, b"schema=1\n")
    legacy = _add(lab, "deny", "dsh", "--model", "other")
    args = ("add", "deny", "--model-origin", "openai", "--note", "pause family", "--duration", "1h")
    assert _override(lab, *args)["override"]["note"] == "pause family"
    rule = _override(lab, *args, "--apply")["override"]
    assert rule["provider"] == "*" and rule["model_origin"] == "openai"
    assert {r["id"] for r in _list(lab)} == {legacy, rule["id"]}
    mcp = lab.serve(client_name="claude-code")
    for name in ("codex", "kimi"):
        refused(mcp.dispatch(name, model="gpt-6.1-terra"), "delegation_denied")
    _revoke(lab, rule["id"])
    assert [r["id"] for r in _list(lab)] == [legacy]
    for options in (("deny", "--model-origin", "unknown"), ("deny", "--model-origin", "bad id"),
                    ("posture", "kimi"), ("deny", "kimi", "--tier", "conserve")):
        result = lab.cli("policy", "override", "add", *options, "--duration", "1h", "--state-dir", lab.root)
        assert result.returncode != 0 and "Traceback" not in result.stderr
    assert mcp.close() == 0
