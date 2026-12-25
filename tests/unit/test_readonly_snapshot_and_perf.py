"""Regressions for leak-proof readonly snapshots, safe temp cleanup, and query hot-path parity."""

from __future__ import annotations

from contextlib import closing
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time

import pytest

from chancery.common import utc_microseconds
from chancery.policy.config import parse_policy
from chancery.policy.store import publish_policy
from chancery.state import DATABASE, readonly
from chancery.state.classify import classify_root
from chancery.state.generation import open_state
from chancery.state.modeb_schema import load_json, read_meta
from chancery.state.modeb_store import UsageUnit
from chancery.usage.budget import collect_completed_grounded_op_stats, policy_usage
from chancery.usage.evidence import iter_usage_evidence
from chancery.usage.modeb import provider_cost_rows
from chancery.usage.pricing import Pricing, _FAST_EXACT
from tests.unit.test_modeb_cli_inspectors import _bind, _reserve


def _tree_snapshot(root: Path) -> dict[str, tuple[int, int, bytes]]:
    out = {}
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root).as_posix()
        st = path.lstat()
        out[rel] = (st.st_mode, st.st_size, path.read_bytes() if path.is_file() else b"")
    return out


def _hot_wal_root(tmp_path: Path) -> tuple[Path, sqlite3.Connection]:
    root = tmp_path / "state"
    with closing(open_state(root)):
        pass
    db = sqlite3.connect(root / "store" / DATABASE)
    db.execute("PRAGMA wal_autocheckpoint=0")
    db.execute("INSERT INTO state_meta VALUES('generation','counters','{\"v\":1,\"task_max\":77}')")
    db.commit()
    assert (root / "store" / f"{DATABASE}-wal").stat().st_size > 0
    return root, db


def _child_env(temp_dir: Path) -> dict[str, str]:
    env = dict(os.environ)
    env["TMPDIR"] = str(temp_dir)
    env["PYTHONPATH"] = str(Path(__file__).resolve().parents[2] / "src")
    return env


def test_readonly_hot_wal_zero_source_writes_and_fallback_parity(tmp_path, monkeypatch):
    temp_dir = tmp_path / "tmp"
    temp_dir.mkdir(mode=0o700)
    monkeypatch.setenv("TMPDIR", str(temp_dir))
    monkeypatch.setattr(readonly, "gettempdir", lambda: str(temp_dir))
    root, writer = _hot_wal_root(tmp_path)
    try:
        before = _tree_snapshot(root)
        # Path 1: native APFS fclonefileat (on macOS) or streaming copy.
        scratch_seen = []

        def inspect(db):
            db_path = Path(db.execute("PRAGMA database_list").fetchone()[2])
            scratch_seen.append(db_path.parent)
            assert db_path.parent.resolve().parent == temp_dir.resolve()
            assert (db_path.parent / readonly._OWNER_LOCK).is_file()
            # P1-2 invariant: bootstrap.close() must NOT checkpoint/delete the private WAL.
            assert (db_path.parent / f"{DATABASE}-wal").stat().st_size > 0
            with pytest.raises(sqlite3.OperationalError, match="readonly"):
                db.execute("DELETE FROM state_meta")
            return read_meta(db, "generation", "counters")["task_max"]

        assert readonly.read_snapshot(root, inspect, private=True, require_wal=True) == 77
        assert _tree_snapshot(root) == before
        assert not list(temp_dir.glob("ch-state-read.*"))
        assert scratch_seen and not scratch_seen[0].exists()

        # Exception inside read callback still cleans up deterministically.
        with pytest.raises(RuntimeError, match="boom"):
            readonly.read_snapshot(root, lambda _db: (_ for _ in ()).throw(RuntimeError("boom")),
                                   private=True, require_wal=True)
        assert not list(temp_dir.glob("ch-state-read.*"))

        # Path 2: explicit streaming fallback (durable=False without fclonefileat).
        monkeypatch.setattr(readonly, "_FCLONEFILEAT", None)
        assert readonly.read_snapshot(root, inspect, private=True, require_wal=True) == 77
        assert _tree_snapshot(root) == before
        assert not list(temp_dir.glob("ch-state-read.*"))

        # Path 3: durable=True backup copy must never use fclonefileat.
        called = []
        monkeypatch.setattr(readonly, "_FCLONEFILEAT", lambda *a: called.append(a) or 0)
        backup_dst = tmp_path / "backup"
        backup_dst.mkdir(mode=0o700)
        readonly.copy_database(root, backup_dst, private=True, durable=True)
        assert not called
        assert (backup_dst / DATABASE).is_file()
        assert (backup_dst / f"{DATABASE}-wal").is_file()
    finally:
        writer.close()


def test_sigterm_cleans_up_snapshot_directory_immediately(tmp_path):
    temp_dir = tmp_path / "tmp"
    temp_dir.mkdir(mode=0o700)
    root, writer = _hot_wal_root(tmp_path)
    script = """
import sys, time
from pathlib import Path
from chancery.state.readonly import read_snapshot

def hold(db):
    print(db.execute("PRAGMA database_list").fetchone()[2], flush=True)
    time.sleep(30)

read_snapshot(Path(sys.argv[1]), hold, private=True, require_wal=True)
"""
    try:
        proc = subprocess.Popen(
            [sys.executable, "-c", script, str(root)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env=_child_env(temp_dir),
        )
        try:
            snap_db = Path(proc.stdout.readline().strip())
            assert snap_db.parent.name.startswith("ch-state-read.")
            assert (snap_db.parent / readonly._OWNER_LOCK).is_file()
            proc.terminate()
            rc = proc.wait(timeout=5)
            assert rc == -signal.SIGTERM
            assert not snap_db.parent.exists()
            assert not list(temp_dir.glob("ch-state-read.*"))
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)
    finally:
        writer.close()


def test_sigkill_orphan_is_automatically_reaped_while_active_reader_is_protected(tmp_path, monkeypatch):
    temp_dir = tmp_path / "tmp"
    temp_dir.mkdir(mode=0o700)
    monkeypatch.setenv("TMPDIR", str(temp_dir))
    monkeypatch.setattr(readonly, "gettempdir", lambda: str(temp_dir))
    root, writer = _hot_wal_root(tmp_path)
    script = """
import sys, time
from pathlib import Path
from chancery.state.readonly import read_snapshot

def hold(db):
    print(db.execute("PRAGMA database_list").fetchone()[2], flush=True)
    sys.stdin.readline()

read_snapshot(Path(sys.argv[1]), hold, private=True, require_wal=True)
"""
    try:
        # 1. Start reader A and SIGKILL it to create a genuine crashed orphan with .owner.lock.
        victim = subprocess.Popen(
            [sys.executable, "-c", script, str(root)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env=_child_env(temp_dir),
        )
        orphan_dir = Path(victim.stdout.readline().strip()).parent
        assert orphan_dir.is_dir()
        victim.kill()
        victim.wait(timeout=5)
        assert orphan_dir.is_dir()

        # 2. Start active reader B holding its own locked snapshot directory.
        active = subprocess.Popen(
            [sys.executable, "-c", script, str(root)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            env=_child_env(temp_dir),
        )
        try:
            active_dir = Path(active.stdout.readline().strip()).parent
            assert active_dir.is_dir()
            # Reader B's own startup reap already cleaned the SIGKILL orphan!
            assert not orphan_dir.exists()

            # Explicit cleanup with min_age=0 must NEVER touch active reader B.
            report = readonly.cleanup_temp_snapshots(
                temp_base=temp_dir, exclude_roots=(root,), apply=True, min_age_seconds=0,
            )
            assert report["removed_count"] == 0
            assert active_dir.is_dir()
            assert any(item["reason"] == "active_lock" for item in report["skipped"])

            # Release reader B cleanly -> zero snapshot directories remain.
            active.stdin.write("\n")
            active.stdin.flush()
            assert active.wait(timeout=5) == 0
            assert not list(temp_dir.glob("ch-state-read.*"))

            # Brand-new 0-byte .owner.lock (simulating the micro-window before creator flocks)
            # must NOT be reaped until aged past the grace threshold.
            init_dir = temp_dir / "ch-state-read.init0001"
            init_dir.mkdir(mode=0o700)
            (init_dir / readonly._OWNER_LOCK).write_bytes(b"")
            assert readonly.reap_orphaned_snapshots(temp_dir, exclude_roots=(root,)) == 0
            assert init_dir.is_dir()
            old_ts = time.time() - 5.0
            os.utime(init_dir / readonly._OWNER_LOCK, (old_ts, old_ts))
            assert readonly.reap_orphaned_snapshots(temp_dir, exclude_roots=(root,)) == 1
            assert not init_dir.exists()
        finally:
            if active.poll() is None:
                active.kill()
                active.wait(timeout=5)
    finally:
        writer.close()


def test_safe_legacy_cleanup_protects_active_recent_symlinks_and_real_state(tmp_path):
    temp_dir = tmp_path / "tmp"
    temp_dir.mkdir(mode=0o700)
    root, writer = _hot_wal_root(tmp_path)
    try:
        # 1. Eligible legacy orphan (no .owner.lock, old mtime, not open).
        old_legacy = temp_dir / "ch-state-read.legacy01"
        old_legacy.mkdir(mode=0o700)
        (old_legacy / DATABASE).write_bytes(b"SQLite format 3\0" + b"\0" * 4080)
        (old_legacy / f"{DATABASE}-wal").write_bytes(b"\x37\x7f\x06\x82" + b"\0" * 1020)
        old_ts = time.time() - 600
        for p in (old_legacy / DATABASE, old_legacy / f"{DATABASE}-wal", old_legacy):
            os.utime(p, (old_ts, old_ts))

        # 2. Recent legacy dir (must be skipped as too_recent).
        recent_legacy = temp_dir / "ch-state-read.recent01"
        recent_legacy.mkdir(mode=0o700)
        (recent_legacy / DATABASE).write_bytes(b"SQLite format 3\0" + b"\0" * 100)

        # 3. Symlink masquerading as ch-state-read.* pointing at the real state root.
        sneaky_link = temp_dir / "ch-state-read.symlink1"
        sneaky_link.symlink_to(root)

        # 4. Directory with unexpected contents (must never be deleted).
        unexpected = temp_dir / "ch-state-read.notours1"
        unexpected.mkdir(mode=0o700)
        (unexpected / "important.txt").write_text("keep me")
        os.utime(unexpected / "important.txt", (old_ts, old_ts))
        os.utime(unexpected, (old_ts, old_ts))

        # 5. Backdated legacy dir actively opened in SQLite WAL mode by a live child process.
        live_legacy = temp_dir / "ch-state-read.liveold1"
        live_legacy.mkdir(mode=0o700)
        readonly.copy_database(root, live_legacy, private=True, durable=False)
        holder = subprocess.Popen(
            [sys.executable, "-c", """
import sqlite3, sys
from pathlib import Path
db = sqlite3.connect((Path(sys.argv[1]) / "state.sqlite3").as_uri() + "?mode=rw", uri=True)
db.execute("BEGIN")
db.execute("SELECT count(*) FROM state_meta").fetchone()
print("READY", flush=True)
sys.stdin.readline()
db.close()
""", str(live_legacy)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            assert holder.stdout.readline().strip() == "READY"
            for child in (*live_legacy.iterdir(), live_legacy):
                os.utime(child, (old_ts, old_ts))

            # Dry run reports only old_legacy and deletes nothing.
            dry = readonly.cleanup_temp_snapshots(
                temp_base=temp_dir, exclude_roots=(root,), apply=False, min_age_seconds=120,
            )
            assert dry["lsof_checked"] is True
            assert dry["candidate_count"] == 1
            assert dry["removed_count"] == 0
            assert dry["items"][0]["path"] == str(old_legacy.resolve())
            assert old_legacy.exists()

            # CLI --apply deletes ONLY old_legacy and preserves all protected entries and real DB.
            cli = subprocess.run(
                [sys.executable, "-c", "from chancery.cli import main; raise SystemExit(main())",
                 "state", "cleanup-temp", "--state-dir", str(root), "--temp-dir", str(temp_dir),
                 "--min-age", "120", "--apply", "--json"],
                capture_output=True, text=True, check=True, env=_child_env(temp_dir),
            )
            applied = json.loads(cli.stdout)
            assert applied["applied"] is True
            assert applied["removed_count"] == 1
            assert not old_legacy.exists()
            assert recent_legacy.is_dir()
            assert sneaky_link.is_symlink()
            assert (unexpected / "important.txt").read_text() == "keep me"
            assert live_legacy.is_dir()
            assert (root / "store" / DATABASE).is_file()
            reasons = {Path(item["path"]).name: item["reason"] for item in applied["skipped"]}
            assert reasons["ch-state-read.recent01"] == "too_recent"
            assert reasons["ch-state-read.symlink1"] == "not_private_directory"
            assert reasons["ch-state-read.notours1"] == "unexpected_contents"
            assert reasons["ch-state-read.liveold1"] in ("active_sqlite_shm", "active_sqlite_db", "open_by_process")

            # Non-finite or negative --min-age values must fail cleanly without unhandled tracebacks.
            for bad_age in ("-1", "nan", "inf"):
                bad_cli = subprocess.run(
                    [sys.executable, "-c", "from chancery.cli import main; raise SystemExit(main())",
                     "state", "cleanup-temp", "--temp-dir", str(temp_dir), "--min-age", bad_age],
                    capture_output=True, text=True, check=False, env=_child_env(temp_dir),
                )
                assert bad_cli.returncode == 2
                assert "Traceback" not in bad_cli.stderr
            with pytest.raises(ValueError, match="finite nonnegative"):
                readonly.cleanup_temp_snapshots(temp_base=temp_dir, min_age_seconds=float("nan"))
        finally:
            holder.stdin.write("\n")
            holder.stdin.flush()
            holder.wait(timeout=5)
    finally:
        writer.close()


def test_load_json_preserves_strict_rejections():
    assert load_json('{"a":1,"b":[true,null,"ok"]}') == {"a": 1, "b": [True, None, "ok"]}
    for bad in (
        '{"a":1,"a":2}',
        "NaN",
        "Infinity",
        "-Infinity",
        "1e400",
        "-1e400",
        '"\\ud800"',
        '"\ud800"',
    ):
        with pytest.raises(ValueError):
            load_json(bad)
    # Scientific-notation float expansion past byte limit must still be rejected.
    compact_floats = "[" + ",".join(["1e15"] * 30) + "]"
    assert len(compact_floats.encode("utf-8")) < 200
    with pytest.raises(ValueError):
        load_json(compact_floats, limit=200)


def test_policy_usage_multi_unit_parity_and_hot_path_speed(tmp_path):
    root = tmp_path / "state"
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    policy_bytes = b"""
schema = 1
[permissions]
codex = { allowed = ["native/native"], default = "native/native" }
dsh = { allowed = ["auto-approve"], default = "auto-approve" }
[delegation.api_channels.dsh]
default_tag = "official"
[delegation.api_channels.dsh.profiles.official]
kind = "official"
pricing_mode = "official_cny_table"
[delegation.budget.dsh]
max_cost_cny_7d = "100"
max_cost_cny_month = "200"
"""
    policy = parse_policy(policy_bytes)
    with open_state(root) as state:
        with state.read() as db:
            rev = read_meta(db, "policy", "current")["revision"]
        publish_policy(state, policy_bytes, expected_revision=rev, source="test")
        # Seed 10 completed multi-unit DSH ops (30 units each = 300 units) + 2 ungrounded ops
        # + 300 Codex frontier rows to exercise index selection and per-op caching.
        for op_idx in range(10):
            ts = now - timedelta(hours=op_idx + 1)
            op = _reserve(state, f"dsh-op-{op_idx}", root, provider="dsh", stamp=utc_microseconds(ts))
            with _bind(state, op) as (ref, _, _), state.write() as tx:
                for u in range(30):
                    tx.apply_usage(UsageUnit(
                        f"dsh-stream-{op_idx}", f"u-{u}", "unit", "dsh-v4", "settled", 0,
                        {"total": 1000, "cache_read": 200, "output": 300},
                        {"provider": "dsh", "billing_dimensions": {
                            "billing_method": "api_equivalent", "route": "standard"}},
                        ref=ref, native_us=utc_microseconds(ts), model="deepseek-v4-pro",
                    ))
                tx.apply_usage(UsageUnit(
                    f"dsh-stream-{op_idx}", f"scan-{op_idx}", "scan", "dsh-v4", "settled", 0,
                    {}, {"provider": "dsh", "native_state": "complete"},
                    ref=ref, native_us=utc_microseconds(ts),
                ))
                tx._db.execute("UPDATE operation SET active=0, business='succeeded' WHERE operation_id=?",
                               (ref.operation_id,))
        for gap_idx in range(2):
            ts = now - timedelta(hours=2 + gap_idx)
            op = _reserve(state, f"dsh-gap-{gap_idx}", root, provider="dsh", stamp=utc_microseconds(ts))
            with _bind(state, op) as (ref, _, _), state.write() as tx:
                tx.apply_usage(UsageUnit(
                    f"dsh-gap-stream-{gap_idx}", f"scan-gap-{gap_idx}", "scan", "dsh-v4", "unknown", 0,
                    {}, {"provider": "dsh", "native_state": "no_native_source"},
                    ref=ref, native_us=utc_microseconds(ts),
                ))
                tx._db.execute("UPDATE operation SET active=0, business='succeeded' WHERE operation_id=?",
                               (ref.operation_id,))
        codex_op = _reserve(state, "codex-noise", root, provider="codex", stamp=utc_microseconds(now - timedelta(hours=2)))
        with _bind(state, codex_op) as (cref, _, _), state.write() as tx:
            for idx in range(300):
                tx.apply_usage(UsageUnit(
                    "codex-frontier", f"f-{idx}", "frontier", "codex-rollout", "observed", 0,
                    {"total": 100}, {"provider": "codex"},
                    ref=cref, native_us=utc_microseconds(now - timedelta(hours=2)),
                ))

        with state.read() as db:
            pricing = Pricing.for_state_root(root, preferences=policy.pricing)
            t0 = time.perf_counter()
            usage = policy_usage(db, policy, now, state_root=root, pricing=pricing)
            elapsed = time.perf_counter() - t0
            assert elapsed < 2.0, f"policy_usage unexpectedly slow: {elapsed:.2f}s"

            dsh_7d = usage["dsh"]["cost_budget"]["windows"]["7d"]
            assert dsh_7d["priced_records"] == 300
            assert dsh_7d["ungrounded_op_count"] == 2
            assert dsh_7d["ungrounded_estimation_basis"] == "historical_op_mean"

            # Verify prefetched single-pass estimate matches standalone collect_completed_grounded_op_stats exactly.
            by_model_cny, all_cny, _, _ = collect_completed_grounded_op_stats(db, "dsh", pricing, now, policy=policy)
            assert len(all_cny) == 10
            expected_per_op = sum(all_cny, Decimal(0)) / Decimal(len(all_cny))
            assert Decimal(dsh_7d["estimated_ungrounded_amount"]) == expected_per_op * Decimal(2)
            assert Decimal(dsh_7d["accounted_amount"]) == Decimal(dsh_7d["grounded_amount"]) + expected_per_op * Decimal(2)

            units, gaps = iter_usage_evidence(db, pricing, policy=policy, provider="dsh")
            assert len(units) == 300 and len(gaps) == 2

        # classify_root on the live WAL leaves zero snapshot dirs behind.
        assert classify_root(root).kind == "mode-b/2"


def test_frozen_settled_row_preserves_full_quote_contract_and_live_pricing_override(tmp_path):
    """P1-1 regression: settled rows with frozen pricing still return full live quote keys."""
    from decimal import DivisionByZero, InvalidOperation

    assert _FAST_EXACT.traps[InvalidOperation] is True
    assert _FAST_EXACT.traps[DivisionByZero] is True

    root = tmp_path / "state"
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    policy_bytes = b"""
schema = 1
[permissions]
dsh = { allowed = ["auto-approve"], default = "auto-approve" }
[delegation.api_channels.dsh]
default_tag = "official"
[delegation.api_channels.dsh.profiles.official]
kind = "official"
pricing_mode = "official_cny_table"
"""
    policy = parse_policy(policy_bytes)
    with open_state(root) as state:
        with state.read() as db:
            rev = read_meta(db, "policy", "current")["revision"]
        publish_policy(state, policy_bytes, expected_revision=rev, source="test")
        op = _reserve(state, "dsh-frozen-op", root, provider="dsh", stamp=utc_microseconds(now - timedelta(hours=1)))
        with _bind(state, op) as (ref, _, _), state.write() as tx:
            tx.apply_usage(UsageUnit(
                "dsh-frozen-stream", "u-1", "unit", "dsh-v4", "settled", 0,
                {"total": 1000, "cache_read": 200, "output": 300},
                {
                    "provider": "dsh",
                    "billing_dimensions": {"billing_method": "api_equivalent", "route": "standard"},
                },
                ref=ref, native_us=utc_microseconds(now - timedelta(hours=1)), model="deepseek-v4-pro",
            ))
            # Simulate a historical frozen settlement recorded under a different price table.
            row_id, raw_basis = tx._db.execute(
                "SELECT id, basis FROM usage_ledger WHERE stream='dsh-frozen-stream' AND kind='unit'"
            ).fetchone()
            basis_doc = json.loads(raw_basis)
            basis_doc.setdefault("evidence", {})["pricing"] = {
                "v": 1,
                "status": "settled",
                "channel_tag": "official",
                "channel_kind": "official",
                "pricing_mode": "official_cny_table",
                "official_cost_usd": "0.9999",
                "cash_currency": "CNY",
                "cash_cost_cny": "0.0123",
                "cash_cost_usd": "0.9999",
                "multiplier": "1",
                "accounting_fx": "7.2",
                "time_tier": "standard",
            }
            tx._db.execute(
                "UPDATE usage_ledger SET basis=? WHERE id=?",
                (json.dumps(basis_doc, separators=(",", ":")), row_id),
            )
            tx._db.execute("UPDATE operation SET active=0, business='succeeded' WHERE operation_id=?",
                           (ref.operation_id,))

        pricing = Pricing.for_state_root(root, preferences=policy.pricing)
        with state.read() as db:
            rows = list(provider_cost_rows(
                db, "dsh", pricing,
                utc_microseconds(now - timedelta(days=1)),
                utc_microseconds(now),
                detailed=True, policy=policy,
            ))
            assert len(rows) == 1
            _, quote, _ = rows[0]
            for expected_key in (
                "currency", "retrieved_on", "rates_usd_per_million", "component_cost_usd",
                "cost_multiplier", "token_components", "unknown_limits", "cost_usd",
                "adjusted_cost_usd", "cash_cost_cny", "cash_provenance",
            ):
                assert expected_key in quote, f"Missing quote key: {expected_key}"
            assert quote["cash_cost_cny"] == "0.0123"
            assert quote["cash_provenance"] == "frozen_unit"
            # Live evidence.quote(pricing) for deepseek-v4-pro != frozen 0.9999.
            assert quote["cost_usd"] is not None and quote["cost_usd"] != "0.9999"


def test_extract_effective_config_and_batched_local_tasks_precedence(tmp_path, monkeypatch):
    from chancery.usage import capacity
    from chancery.usage.task_summary import _extract_effective_config, task_summary

    # Verify Python extractor matches SQL _effective() rules across v3, v2, and invalid payloads.
    v3_cfg = json.dumps({
        "v": 3,
        "sections": {"effective": ["ok", 1, {
            "model": "gpt-6.3-astra", "reasoning_effort": "high", "service_tier": "priority",
        }]},
    })
    assert _extract_effective_config(v3_cfg, "c1", "op1") == ("gpt-6.3-astra", "high", "priority")

    v2_cfg = json.dumps({
        "v": 2,
        "effective": {
            "model": {"level": "server_reported", "value": "kimi-k3.2-flash",
                      "native_ref": {"connection_id": "c1", "operation_id": "op1"}},
            "reasoning_effort": {"level": "server_reported", "value": "medium",
                                 "native_ref": {"connection_id": "c1", "operation_id": "op1", "extra": 1}},
            "service_tier": {"level": "requested", "value": "fast",
                             "native_ref": {"connection_id": "c1", "operation_id": "op1"}},
        },
    })
    assert _extract_effective_config(v2_cfg, "c1", "op1") == ("kimi-k3.2-flash", None, None)
    assert _extract_effective_config(v2_cfg, "c1", "wrong-op") == (None, None, None)
    assert _extract_effective_config("{not json", "c1", "op1") == (None, None, None)
    assert _extract_effective_config(None, "c1", "op1") == (None, None, None)

    # Verify batched local_tasks preserves exact row_limit precedence over task_limit on the same page,
    # and counts operations with zero usage rows identically to LEFT JOIN.
    root = tmp_path / "batched"
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    kimi_v3_cfg = json.dumps({
        "v": 3,
        "sections": {"effective": ["ok", 1, {
            "model": "kimi-k3.2-flash", "reasoning_effort": "high", "service_tier": "priority",
        }]},
    })
    with open_state(root) as state:
        for i in range(3):
            ts = utc_microseconds(now - timedelta(minutes=10 - i))
            op = _reserve(state, f"k-{i}", root, provider="kimi", stamp=ts)
            with _bind(state, op) as (ref, _, _), state.write() as tx:
                if i == 0:
                    for u in range(4):
                        tx.apply_usage(UsageUnit(
                            f"s-{i}", f"u-{u}", "unit", "kimi-wire", "settled", 0,
                            {"total": 100}, {"provider": "kimi"},
                            ref=ref, native_us=ts + 1000, model="kimi-k3.2-flash",
                        ))
                tx._db.execute(
                    "UPDATE turn SET terminal_us=?, terminal_kind='completed', terminal_basis='\"native\"', config=? WHERE op=(SELECT id FROM operation WHERE operation_id=?)",
                    (ts + 2000, kimi_v3_cfg, ref.operation_id),
                )
                tx._db.execute("UPDATE operation SET active=0, business='succeeded' WHERE operation_id=?",
                               (ref.operation_id,))

        with state.read() as db:
            # 1 op with 4 units + 2 ops with 0 units = 6 LEFT JOIN rows total.
            tasks, excluded = capacity.local_tasks(db, {"kimi"}, now)
            assert len(tasks) == 1 and excluded == {"kimi": 2}
            # Task 0 alone uses 4 rows; task 1 uses 1 row -> 5 rows > _ROW_LIMIT=4.
            # Task 2 would exceed _TASK_LIMIT=2 on the same page, but row_limit on task 1 happens first.
            monkeypatch.setattr(capacity, "_ROW_LIMIT", 4)
            monkeypatch.setattr(capacity, "_TASK_LIMIT", 2)
            assert capacity.local_tasks(db, {"kimi"}, now) == ([], {"row_limit": 1})
            # With _ROW_LIMIT=5, tasks 0+1 fit (5 rows) and task 2 triggers task_limit.
            monkeypatch.setattr(capacity, "_ROW_LIMIT", 5)
            assert capacity.local_tasks(db, {"kimi"}, now) == ([], {"task_limit": 1})
            # task_summary also succeeds on the same data.
            summary = task_summary(db, {"kimi"}, now=now)
            assert len(summary["task_usage"]) == 1


def test_precomputed_evidence_matches_standalone_economics_and_pacing(tmp_path):
    from chancery.usage.economics_cli import evaluate_pacing_and_ranking
    from chancery.usage.quota_economics import _read_operation_intervals, evaluate_subscription_economics

    root = tmp_path / "econ"
    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    policy_bytes = b"""
schema = 1
[permissions]
codex = { allowed = ["native/native"], default = "native/native" }
dsh = { allowed = ["auto-approve"], default = "auto-approve" }
[delegation.api_channels.dsh]
default_tag = "official"
[delegation.api_channels.dsh.profiles.official]
kind = "official"
pricing_mode = "official_cny_table"
"""
    policy = parse_policy(policy_bytes)
    with open_state(root) as state:
        with state.read() as db:
            rev = read_meta(db, "policy", "current")["revision"]
        publish_policy(state, policy_bytes, expected_revision=rev, source="test")
        ts = utc_microseconds(now - timedelta(hours=1))
        op = _reserve(state, "c-op", root, provider="codex", stamp=ts)
        with _bind(state, op) as (ref, _, _), state.write() as tx:
            tx.apply_usage(UsageUnit(
                "c-stream", "u-1", "unit", "codex-rollout", "settled", 0,
                {"input": 1000, "cache_read": 200, "output": 300, "total": 1300},
                {"provider": "codex"},
                ref=ref, native_us=ts + 1000, model="gpt-6.3-astra",
            ))
            tx._db.execute("UPDATE operation SET active=0, business='succeeded' WHERE operation_id=?",
                           (ref.operation_id,))
        with state.read() as db:
            pricing = Pricing.for_state_root(root, preferences=policy.pricing)
            now_us = utc_microseconds(now)
            since_us = now_us - 28 * 86400 * 1_000_000
            all_units, all_gaps = iter_usage_evidence(
                db, pricing, policy=policy, providers=("codex", "dsh"), since_us=since_us, until_us=now_us,
            )
            intervals = _read_operation_intervals(db, policy, ("codex",), since_us, now_us)
            sub_ev = (
                [u for u in all_units if u.provider == "codex" and u.billing_model == "subscription"],
                [g for g in all_gaps if g.provider == "codex" and g.billing_model == "subscription"],
            )
            e_direct = evaluate_subscription_economics(db, policy, pricing, providers=("codex", "dsh"), now=now)
            e_shared = evaluate_subscription_economics(
                db, policy, pricing, providers=("codex", "dsh"), now=now,
                precomputed_evidence=sub_ev, precomputed_op_intervals=intervals,
            )
            assert e_direct == e_shared

            p_direct = evaluate_pacing_and_ranking(
                db, policy, pricing, {}, {}, providers=("codex", "dsh"), now=now,
            )
            p_shared = evaluate_pacing_and_ranking(
                db, policy, pricing, {}, {}, providers=("codex", "dsh"), now=now,
                precomputed_evidence=(all_units, all_gaps), precomputed_op_intervals=intervals,
            )
            assert p_direct == p_shared
