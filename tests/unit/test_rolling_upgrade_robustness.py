"""Regression tests for rolling-upgrade robustness, terminal state retirement, and orphan fence recovery."""

from __future__ import annotations

from concurrent.futures import Future
from contextlib import closing, contextmanager, nullcontext
import json
from pathlib import Path
from queue import Queue
import sqlite3
from threading import Event, Thread
from types import SimpleNamespace

import pytest

from chancery import control
from chancery.agents import provider_bindings, quota_cli
from chancery.agents.provider_bindings import (
    BindingMonitor,
    CCSwitchSnapshot,
    LiveCCSwitchCard,
)
from chancery.cli import main as cli_main
from chancery.hosts import modeb_codex
from chancery.providers import EXECUTOR_PROVIDERS
from chancery.state import (
    InvalidStateRoot,
    MaintenancePendingError,
    StaleStateError,
    StateBusy,
    StateClosedError,
    StateError,
    UnsafeStatePath,
    changes as state_changes,
    is_maintenance_pending_error,
    is_terminal_state_error,
    modeb_audit,
    modeb_schema,
)
from chancery.state.modeb_locks import LeaseBusy, LeaseRegistry, _binding_marker
from chancery.state.modeb_store import ModeBError, ModeBState, StaleGenerationError
from chancery.state.policy_file import INITIAL_POLICY
from chancery.tasks.modeb import ModeBTaskService
from chancery.tasks.modeb_controller import ModeBController
from chancery.common import ToolError
from chancery.usage import modeb as usage_modeb
from chancery.usage.collector import Collector


def _busy_sqlite_error() -> sqlite3.OperationalError:
    exc = sqlite3.OperationalError("database is locked")
    exc.sqlite_errorcode = sqlite3.SQLITE_BUSY
    return exc


def _tree_snapshot(root: Path) -> dict[str, tuple[int, int, bytes]]:
    out = {}
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root).as_posix()
        st = path.lstat()
        out[rel] = (st.st_mode, st.st_size, path.read_bytes() if path.is_file() else b"")
    return out


def _kimi_card(fp: str) -> LiveCCSwitchCard:
    return LiveCCSwitchCard(
        provider="kimi",
        app_type="kimi",
        card_fp=fp,
        card_short_id=fp[:8],
        display_name="Kimi Card",
        category="official",
        provider_type="kimi_oauth",
        cost_multiplier_hint=None,
        is_current=True,
        mode_hint="subscription",
    )


def _enable_cc_switch_consent(state: ModeBState) -> None:
    with state.write() as tx:
        tx.put_meta("inventory", "config/settings", {
            "v": 1,
            "observed_us": 1,
            "settings": {
                "cc_switch_consent": "yes",
                "consent_at": "2026-12-25T00:00:00Z",
                "managed_paths": {},
                "cc_switch_versions": [],
            },
        })


def test_terminal_state_error_classification_invariants():
    assert is_terminal_state_error(StaleGenerationError("stale", "Mode B generation changed"))
    assert is_terminal_state_error(StaleStateError("Mode B maintenance lock identity changed"))
    assert is_terminal_state_error(StateClosedError("Mode B state is closed"))
    assert is_terminal_state_error(InvalidStateRoot())
    assert is_terminal_state_error(UnsafeStatePath("Unsafe state path"))

    # Per-task CAS stale errors, busy errors, and offline maintenance are NOT terminal handle errors.
    assert not is_terminal_state_error(ModeBError("stale", "Task epoch or revision changed"))
    assert not is_terminal_state_error(ModeBError("busy", "Mode B local writer is busy"))
    assert not is_terminal_state_error(StateBusy("Mode B state is busy"))
    assert not is_terminal_state_error(MaintenancePendingError("Mode B state maintenance is pending"))
    assert not is_terminal_state_error(StateError("Generic transient state error"))
    assert not is_terminal_state_error(sqlite3.OperationalError("database is locked"))
    assert not is_terminal_state_error(None)

    assert is_maintenance_pending_error(MaintenancePendingError("Mode B state maintenance is pending"))
    assert not is_maintenance_pending_error(StaleGenerationError("stale", "Mode B generation changed"))
    assert not is_maintenance_pending_error(StateBusy("busy"))
    assert not is_maintenance_pending_error(None)


@pytest.mark.parametrize("mutation", [
    "unknown_index",
    "delete_identity",
    "corrupt_schema_digest",
    "rename_state_meta",
])
def test_open_state_raises_stale_generation_error_on_schema_or_identity_drift(tmp_path, mutation):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as old_state:
        with old_state.read() as db:
            assert db.execute("SELECT 1").fetchone()[0] == 1

        with closing(sqlite3.connect(old_state.db_path)) as newer_db:
            if mutation == "unknown_index":
                newer_db.execute("CREATE INDEX future_perf_idx ON usage_ledger(kind)")
            elif mutation == "delete_identity":
                newer_db.execute("DELETE FROM state_meta WHERE ns='generation' AND k='identity'")
            elif mutation == "corrupt_schema_digest":
                newer_db.execute(
                    "UPDATE state_meta SET value=json_set(value,'$.schema_digest','deadbeef') "
                    "WHERE ns='generation' AND k='identity'"
                )
            elif mutation == "rename_state_meta":
                newer_db.execute("ALTER TABLE state_meta RENAME TO state_meta_vnext")
            newer_db.commit()

        with pytest.raises(StaleGenerationError, match="Mode B generation changed") as exc_info:
            with old_state.read():
                pass
        assert isinstance(exc_info.value, ModeBError)
        assert exc_info.value.code == "stale"
        assert is_terminal_state_error(exc_info.value)

        # Freshly opening the root with strict validation must still reject unknown schema/identity.
        with pytest.raises(StateError):
            with ModeBState.open(root):
                pass


def test_open_state_classifies_vanished_db_or_fixed_lock_as_terminal(tmp_path):
    root1 = tmp_path / "state_missing_db"
    with ModeBState.initialize(root1) as state1:
        state1.db_path.unlink()
        with pytest.raises(StaleGenerationError) as exc_info:
            with state1.read():
                pass
        assert is_terminal_state_error(exc_info.value)
        monitor = BindingMonitor(cc_dir=tmp_path, state=state1)
        assert monitor._synchronize().retry is None
        assert monitor._retired is True
        assert not state1.leases.pending_bindings(EXECUTOR_PROVIDERS)

    root2 = tmp_path / "state_missing_lock"
    with ModeBState.initialize(root2) as state2:
        (root2 / "locks" / "registry.lock").unlink()
        with pytest.raises(StaleStateError) as exc_info2:
            with state2.read():
                pass
        assert is_terminal_state_error(exc_info2.value)


def test_read_identity_maps_sqlite_busy_to_state_busy_not_terminal(monkeypatch):
    def busy_read_meta(db, ns, key):
        raise _busy_sqlite_error()

    monkeypatch.setattr(modeb_schema, "read_meta", busy_read_meta)
    with pytest.raises(StateBusy, match="busy") as exc_info:
        modeb_schema.read_identity(object())
    assert not is_terminal_state_error(exc_info.value)


@pytest.mark.parametrize("errcode", [sqlite3.SQLITE_INTERRUPT, sqlite3.SQLITE_IOERR])
def test_verify_database_keeps_sqlite_interrupt_and_ioerr_non_terminal(tmp_path, monkeypatch, errcode):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as state:
        def failing_read_meta(db, ns, key):
            exc = sqlite3.OperationalError("transient sqlite read error")
            exc.sqlite_errorcode = errcode
            raise exc

        monkeypatch.setattr(modeb_schema, "read_meta", failing_read_meta)
        with pytest.raises(StateError) as exc_info:
            with state.read():
                pass
        assert not isinstance(exc_info.value, StaleGenerationError)
        assert not is_terminal_state_error(exc_info.value)


@pytest.mark.parametrize("mutation", ["unknown_index", "delete_identity", "corrupt_schema_digest", "rename_state_meta"])
def test_binding_monitor_retires_without_poisoning_locks_on_schema_or_identity_upgrade(tmp_path, monkeypatch, mutation):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as old_state:
        with closing(sqlite3.connect(old_state.db_path)) as newer_db:
            if mutation == "unknown_index":
                newer_db.execute("CREATE INDEX future_perf_idx ON usage_ledger(kind)")
            elif mutation == "delete_identity":
                newer_db.execute("DELETE FROM state_meta WHERE ns='generation' AND k='identity'")
            elif mutation == "corrupt_schema_digest":
                newer_db.execute(
                    "UPDATE state_meta SET value=json_set(value,'$.schema_digest','deadbeef') "
                    "WHERE ns='generation' AND k='identity'"
                )
            elif mutation == "rename_state_meta":
                newer_db.execute("ALTER TABLE state_meta RENAME TO state_meta_vnext")
            newer_db.commit()

        closed_readers = []

        class FakeReader:
            db = None

            def start(self, timeout=2.5):
                return True

            def close(self):
                closed_readers.append(True)

        monitor = BindingMonitor(cc_dir=tmp_path, state=old_state)
        result = monitor._synchronize()
        assert result.retry is None
        assert monitor._retired is True
        assert monitor._retry is False
        assert not old_state.leases.pending_bindings(EXECUTOR_PROVIDERS)

        # Repeated loop run exits immediately on startup/event and tears down its reader without planting locks.
        monitor2 = BindingMonitor(cc_dir=tmp_path, state=old_state)
        monitor2._reader = FakeReader()
        monitor2._stop_r = -1
        monkeypatch.setattr(monitor2, "_open_watch_fds", lambda: [])

        class NeverCalledQueue:
            def control(self, changes, maximum, timeout):
                if changes:
                    return []
                pytest.fail("Retired BindingMonitor must exit before polling kqueue")

            def close(self):
                pass

        fake_select = SimpleNamespace(
            kqueue=NeverCalledQueue,
            kevent=lambda *a, **kw: None,
            KQ_FILTER_READ=1,
            KQ_FILTER_VNODE=2,
            KQ_EV_CLEAR=8,
            KQ_EV_ADD=1,
            KQ_EV_ENABLE=2,
            KQ_EV_ERROR=4,
            KQ_NOTE_WRITE=1,
            KQ_NOTE_EXTEND=2,
            KQ_NOTE_DELETE=4,
            KQ_NOTE_RENAME=8,
            KQ_NOTE_REVOKE=32,
        )
        monkeypatch.setattr(provider_bindings, "select", fake_select)
        monitor2._loop()
        assert monitor2._retired is True
        assert closed_readers == [True]
        assert not old_state.leases.pending_bindings(EXECUTOR_PROVIDERS)


def test_binding_monitor_real_mid_write_upgrade_preserves_aba_and_heals(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as old_state:
        _enable_cc_switch_consent(old_state)
        snap_a = CCSwitchSnapshot(status="ok", active_cards={"kimi": _kimi_card("card-a" * 8)}, db_mtime_us=10)
        snap_b = CCSwitchSnapshot(status="ok", active_cards={"kimi": _kimi_card("card-b" * 8)}, db_mtime_us=20)
        current_snap = {"snap": snap_a}
        monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *a, **kw: current_snap["snap"])

        assert provider_bindings.sync_cc_switch_transitions(old_state)
        with old_state.read() as db:
            gen_after_a = provider_bindings.read_binding_state(db, "kimi").binding_generation

        # Switch Kimi to card B and inject a REAL schema upgrade between state.read() and state.write().
        current_snap["snap"] = snap_b
        orig_write = old_state.write
        injected = {"done": False}

        def upgrade_before_write(*args, **kwargs):
            if not injected["done"]:
                injected["done"] = True
                with closing(sqlite3.connect(old_state.db_path)) as newer_db:
                    newer_db.execute("CREATE INDEX future_mid_write_idx ON usage_ledger(kind)")
                    newer_db.commit()
            return orig_write(*args, **kwargs)

        monkeypatch.setattr(old_state, "write", upgrade_before_write)
        monitor = BindingMonitor(cc_dir=tmp_path, state=old_state)
        result = monitor._synchronize()
        assert injected["done"] is True
        assert result.retry is None
        assert monitor._retired is True
        assert monitor._retry is False
        # Only Kimi's genuine uncommitted transition leaves an ABA marker (never the other 4 providers).
        assert old_state.leases.pending_bindings(EXECUTOR_PROVIDERS) == {"kimi"}

        # Once retired, subsequent calls do nothing and never plant more markers.
        assert monitor._synchronize().retry is None
        assert old_state.leases.pending_bindings(EXECUTOR_PROVIDERS) == {"kimi"}

        # Remove the simulated future index (representing a newer binary that accepts the schema)
        # and verify recovery claims Kimi's abandoned marker, bumps generation, and clears it.
        with closing(sqlite3.connect(old_state.db_path)) as newer_db:
            newer_db.execute("DROP INDEX future_mid_write_idx")
            newer_db.commit()

    with ModeBState.open(root) as new_state:
        assert provider_bindings.recover_abandoned_binding_transitions(new_state) is True
        assert not new_state.leases.pending_bindings(EXECUTOR_PROVIDERS)
        with new_state.read() as db:
            assert provider_bindings.read_binding_state(db, "kimi").binding_generation > gen_after_a


def test_binding_monitor_does_not_poison_locks_on_closed_state_or_maintenance(tmp_path, monkeypatch):
    root = tmp_path / "state"
    state = ModeBState.initialize(root)
    try:
        _enable_cc_switch_consent(state)
        snap_b = CCSwitchSnapshot(status="ok", active_cards={"kimi": _kimi_card("card-b" * 8)}, db_mtime_us=20)
        monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *a, **kw: snap_b)
        monitor = BindingMonitor(cc_dir=tmp_path, state=state)
        maint = root / "maintenance.json"
        maint.write_text("{}", encoding="utf-8")
        try:
            res = monitor._synchronize()
            assert res.retry == "state"
            assert monitor._retired is False
            assert monitor._retry is True
            assert not state.leases.pending_bindings(EXECUTOR_PROVIDERS)
        finally:
            maint.unlink()

        # Closing state before _transition_writer starts fails fast via _verify_root() with zero markers.
        orig_read = state.read

        def close_after_read():
            ctx = orig_read()

            class ClosingAfterRead:
                def __enter__(self):
                    return ctx.__enter__()

                def __exit__(self, exc_type, exc, tb):
                    out = ctx.__exit__(exc_type, exc, tb)
                    state.close()
                    return out

            return ClosingAfterRead()

        monkeypatch.setattr(state, "read", close_after_read)
        res_closed = monitor._synchronize()
        assert res_closed.retry is None
        assert monitor._retired is True
        assert res_closed.changed is False
        assert not list((root / "locks").glob("*.binding.*.lease"))
    finally:
        state.close()


def test_binding_monitor_still_fences_on_transient_sqlite_busy(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as state:
        monitor = BindingMonitor(cc_dir=tmp_path, state=state)

        def busy_read():
            raise _busy_sqlite_error()

        monkeypatch.setattr(state, "read", busy_read)
        res = monitor._synchronize()
        assert res.retry == "state"
        assert monitor._retired is False
        assert monitor._retry is True
        assert state.leases.pending_bindings(EXECUTOR_PROVIDERS) == set(EXECUTOR_PROVIDERS)


def test_binding_fence_and_recovery_never_clobber_active_writer_or_skip_adopted_bump(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as state:
        _enable_cc_switch_consent(state)
        snap_a = CCSwitchSnapshot(status="ok", active_cards={"kimi": _kimi_card("card-a" * 8)}, db_mtime_us=10)
        snap_b = CCSwitchSnapshot(status="ok", active_cards={"kimi": _kimi_card("card-b" * 8)}, db_mtime_us=20)
        current = {"snap": snap_a}
        monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *a, **kw: current["snap"])
        assert provider_bindings.sync_cc_switch_transitions(state)

        # Case 1 (P0 interleaving): Codex has an abandoned marker, Kimi has an ACTIVE flock-held marker
        # AND Kimi's card also changed. Recovery/sync must ONLY heal Codex and leave Kimi's exact inode intact.
        with state.leases.fence_bindings(["codex"], clear_on_success=False):
            pass
        current["snap"] = snap_b
        with state.leases.fence_bindings(["kimi"], clear_on_success=False) as live_fence:
            assert live_fence.owned == frozenset({"kimi"})
            kimi_marker = _binding_marker(state.leases.directory, state.leases._generation_tag, "kimi")
            kimi_inode_before = kimi_marker.lstat().st_ino
            res = provider_bindings._scan_cc_switch_transitions(state, overflow=False)
            assert res.changed is True
            assert res.retry == "state"
            assert state.leases.pending_bindings(EXECUTOR_PROVIDERS) == {"kimi"}
            assert kimi_marker.lstat().st_ino == kimi_inode_before

            # Dedicated recovery also leaves Kimi's active lock untouched.
            assert provider_bindings.recover_abandoned_binding_transitions(state) is False
            assert state.leases.pending_bindings(EXECUTOR_PROVIDERS) == {"kimi"}
            assert kimi_marker.lstat().st_ino == kimi_inode_before

        # Once the live writer releases Kimi's marker without clearing it, recovery heals Kimi cleanly.
        assert provider_bindings.recover_abandoned_binding_transitions(state) is True
        assert not state.leases.pending_bindings(EXECUTOR_PROVIDERS)

        # Case 2 (P0 interleaving): Recovery starts while Codex looks abandoned at gen N, then another writer
        # bumps gen to N+1 and live writer L holds a new Codex marker. R must NOT unlink L's marker.
        with state.leases.fence_bindings(["codex"], clear_on_success=False):
            pass
        with state.read() as db:
            codex_gen_n = provider_bindings.read_binding_state(db, "codex").binding_generation
        # Cleanly advance Codex to N+1 and let live writer L hold a fresh marker.
        with state.write(notify=False) as tx:
            provider_bindings.bump_binding_generation(tx, "codex", observed_us=30, force=True)
        with state.leases.fence_bindings(["codex"], clear_on_success=False):
            pass
        # Replace abandoned marker with a fresh live-locked marker held by L.
        codex_marker = _binding_marker(state.leases.directory, state.leases._generation_tag, "codex")
        codex_marker.unlink()
        with state.leases.fence_bindings(["codex"]) as active_codex:
            assert active_codex.owned == frozenset({"codex"})
            codex_inode = codex_marker.lstat().st_ino
            assert provider_bindings.recover_abandoned_binding_transitions(state) is False
            assert codex_marker.exists() and codex_marker.lstat().st_ino == codex_inode
            with state.leases.fence_bindings(["codex"]) as contender:
                assert contender.owned == frozenset()
                assert contender.busy == frozenset({"codex"})
            assert codex_marker.exists() and codex_marker.lstat().st_ino == codex_inode

        # Case 3: Adopted abandoned marker ALWAYS bumps generation even if generation changed after initial read.
        with state.leases.fence_bindings(["codex"], clear_on_success=False):
            pass
        with state.read() as db:
            gen_before_adopt = provider_bindings.read_binding_state(db, "codex").binding_generation
        assert gen_before_adopt > codex_gen_n
        assert provider_bindings.recover_abandoned_binding_transitions(state) is True
        assert not state.leases.pending_bindings(["codex"])
        with state.read() as db:
            assert provider_bindings.read_binding_state(db, "codex").binding_generation == gen_before_adopt + 1


def test_binding_monitor_preserves_aba_across_fence_busy_and_post_commit_cleanup_busy(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as state:
        _enable_cc_switch_consent(state)
        card_a = _kimi_card("card-a" * 8)
        card_b = _kimi_card("card-b" * 8)
        codex_card_a = LiveCCSwitchCard(
            provider="codex", app_type="codex", card_fp="c" * 64, card_short_id="cccccccc",
            display_name="CodexA", category="official", provider_type="codex_oauth",
            cost_multiplier_hint=None, is_current=True, mode_hint="subscription",
        )
        codex_card_b = LiveCCSwitchCard(
            provider="codex", app_type="codex", card_fp="d" * 64, card_short_id="dddddddd",
            display_name="CodexB", category="official", provider_type="codex_oauth",
            cost_multiplier_hint=None, is_current=True, mode_hint="subscription",
        )
        # Seed Kimi with estimated card_time (observed_us=50, cc_db_mtime_us=None) so earlier mtime=25 actually backfills!
        with state.write(notify=False) as tx:
            provider_bindings.bump_binding_generation(
                tx, "kimi", observed_us=50, cc_card_fp=card_a.card_fp,
                cc_db_mtime_us=None, billing_model="subscription",
            )
            provider_bindings.bump_binding_generation(
                tx, "codex", observed_us=50, cc_card_fp=codex_card_a.card_fp,
                cc_db_mtime_us=50, billing_model="subscription",
            )
        with state.read() as db:
            kimi_before = provider_bindings.read_binding_state(db, "kimi")
            gen1 = kimi_before.binding_generation
            assert gen1 == 1 and kimi_before.card_time_estimated is True and kimi_before.card_changed_us == 50

        current = {"snap": CCSwitchSnapshot(status="ok", active_cards={"kimi": card_b, "codex": codex_card_a}, db_mtime_us=20)}
        monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *a, **kw: current["snap"])
        monitor2 = BindingMonitor(cc_dir=tmp_path, state=state)

        # 1) M1 holds LOCK_EX on Kimi to backfill an earlier timestamp (50 -> 25) without bumping generation
        # while M2 observes switch to B and hits fence.busy.
        with state.leases.fence_bindings(["kimi"]):
            res_busy = monitor2._synchronize()
            assert res_busy.changed is False
            assert res_busy.retry == "state"
            assert monitor2._pending_busy == {"kimi": gen1}
            with state.write(notify=False) as tx:
                provider_bindings.bump_binding_generation(
                    tx, "kimi", observed_us=55, cc_card_fp=card_a.card_fp,
                    cc_db_mtime_us=25, billing_model="subscription",
                )

        with state.read() as db:
            kimi_backfilled = provider_bindings.read_binding_state(db, "kimi")
            assert kimi_backfilled.binding_generation == gen1
            assert kimi_backfilled.card_changed_us == 25
            assert kimi_backfilled.card_time_estimated is False

        # Card returns to A before M2 retries; M2 MUST still bump generation for A -> B -> A.
        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_a, "codex": codex_card_a}, db_mtime_us=25)
        res_retry = monitor2._synchronize()
        assert res_retry.changed is True
        assert monitor2._pending_busy == {}
        with state.read() as db:
            gen2 = provider_bindings.read_binding_state(db, "kimi").binding_generation
            assert gen2 == gen1 + 1

        # 2) Mixed ownership (owned={"codex"}, busy={"kimi"}) + transaction ModeBError("busy") preserves Kimi ABA.
        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_b, "codex": codex_card_b}, db_mtime_us=60)
        orig_write = state.write

        @contextmanager
        def failing_write(*a, **kw):
            raise ModeBError("busy", "database is locked")
            yield

        with state.leases.fence_bindings(["kimi"]):
            monkeypatch.setattr(state, "write", failing_write)
            res_mixed_tx = monitor2._synchronize()
            assert res_mixed_tx.retry == "state"
            assert monitor2._pending_busy == {"kimi": gen2}
            monkeypatch.setattr(state, "write", orig_write)

        # Kimi returns to A before retry; Kimi MUST still bump despite Codex having owned its own fence earlier.
        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_a, "codex": codex_card_b}, db_mtime_us=65)
        res_mixed_retry = monitor2._synchronize()
        assert res_mixed_retry.changed is True
        assert monitor2._pending_busy == {}
        with state.read() as db:
            gen3 = provider_bindings.read_binding_state(db, "kimi").binding_generation
            assert gen3 == gen2 + 1

        # 3) Mixed ownership (owned={"codex"}, busy={"kimi"}) + post-commit cleanup LeaseBusy preserves Kimi ABA
        # and does NOT widen fences to all 5 EXECUTOR_PROVIDERS!
        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_b, "codex": codex_card_a}, db_mtime_us=70)
        orig_fence = state.leases.fence_bindings

        @contextmanager
        def failing_cleanup_fence(providers, *, clear_on_success=True):
            with orig_fence(providers, clear_on_success=False) as fence:
                yield fence
                raise LeaseBusy("registry busy during cleanup")

        with orig_fence(["kimi"]):
            monkeypatch.setattr(state.leases, "fence_bindings", failing_cleanup_fence)
            res_cleanup = monitor2._synchronize()
            assert res_cleanup.retry == "state"
            assert monitor2._pending_busy == {"kimi": gen3}
            assert state.leases.pending_bindings(EXECUTOR_PROVIDERS) == {"codex", "kimi"}
            monkeypatch.setattr(state.leases, "fence_bindings", orig_fence)

        # Kimi returns to A; next scan still bumps Kimi and heals Codex's abandoned cleanup marker.
        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_a, "codex": codex_card_a}, db_mtime_us=75)
        res_cleanup_retry = monitor2._synchronize()
        assert res_cleanup_retry.changed is True
        assert monitor2._pending_busy == {}
        with state.read() as db:
            gen4 = provider_bindings.read_binding_state(db, "kimi").binding_generation
            assert gen4 == gen3 + 1

        # 4) Pre-fence _verify_root() transient OSError stays contained (no widening to all 5 providers)
        # and preserves the narrowed Kimi ABA observation in _pending_busy.
        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_b, "codex": codex_card_a}, db_mtime_us=80)
        orig_verify = state._verify_root
        verify_hits = {"n": 0}

        def flaky_verify():
            verify_hits["n"] += 1
            if verify_hits["n"] == 2:
                raise OSError("transient lstat failure before fencing")
            return orig_verify()

        monkeypatch.setattr(state, "_verify_root", flaky_verify)
        res_prefence = monitor2._synchronize()
        monkeypatch.setattr(state, "_verify_root", orig_verify)
        assert res_prefence.retry == "state"
        assert monitor2._pending_busy == {"kimi": gen4}
        assert state.leases.pending_bindings(EXECUTOR_PROVIDERS) == set()

        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_a, "codex": codex_card_a}, db_mtime_us=85)
        res_prefence_retry = monitor2._synchronize()
        assert res_prefence_retry.changed is True
        assert monitor2._pending_busy == {}
        with state.read() as db:
            gen5 = provider_bindings.read_binding_state(db, "kimi").binding_generation
            assert gen5 == gen4 + 1

        # 5) Consecutive busy observations across a generation advance during mixed-ownership failure:
        # older _pending_busy[kimi]=gen5 MUST be superseded by gen6 (not retained via setdefault),
        # otherwise a subsequent B -> C -> B ABA transition after gen6 would be treated as settled and lost.
        card_c = _kimi_card("card-c" * 8)
        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_b, "codex": codex_card_a}, db_mtime_us=90)
        with orig_fence(["kimi"]):
            res_busy_n = monitor2._synchronize()
            assert res_busy_n.retry == "state"
            assert monitor2._pending_busy == {"kimi": gen5}
            # Another writer advances kimi from gen5 -> gen6 (card_b) while monitor2 still holds gen5.
            with orig_write(notify=False) as tx:
                provider_bindings.bump_binding_generation(
                    tx, "kimi", observed_us=92, cc_card_fp=card_b.card_fp,
                    cc_db_mtime_us=92, billing_model="subscription",
                )
        with state.read() as db:
            gen6 = provider_bindings.read_binding_state(db, "kimi").binding_generation
            assert gen6 == gen5 + 1

        # Before retry clears gen5, kimi switches card_b -> card_c (busy again) and codex switches (owned)
        # while state.write fails with ModeBError("busy") -> _FencedWriteFailure must supersede gen5 with gen6!
        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_c, "codex": codex_card_b}, db_mtime_us=95)
        with orig_fence(["kimi"]):
            monkeypatch.setattr(state, "write", failing_write)
            res_consecutive = monitor2._synchronize()
            assert res_consecutive.retry == "state"
            assert monitor2._pending_busy == {"kimi": gen6}
            monkeypatch.setattr(state, "write", orig_write)

        # Kimi returns card_c -> card_b (ABA at gen6); retry MUST bump gen6 -> gen6 + 1.
        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_b, "codex": codex_card_b}, db_mtime_us=100)
        res_consecutive_retry = monitor2._synchronize()
        assert res_consecutive_retry.changed is True
        assert monitor2._pending_busy == {}
        with state.read() as db:
            assert provider_bindings.read_binding_state(db, "kimi").binding_generation == gen6 + 1


def test_adopted_abandoned_marker_preserves_newer_card_fields_on_concurrent_advance(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as state:
        _enable_cc_switch_consent(state)
        card_a = _kimi_card("card-a" * 8)
        card_b = _kimi_card("card-b" * 8)
        card_c = _kimi_card("card-c" * 8)
        current = {"snap": CCSwitchSnapshot(status="ok", active_cards={"kimi": card_a}, db_mtime_us=10)}
        monkeypatch.setattr(provider_bindings, "probe_live_cc_switch", lambda *a, **kw: current["snap"])
        assert provider_bindings.sync_cc_switch_transitions(state)

        # Scan observes card B at gen=1, then BEFORE fence_bindings runs, a concurrent writer advances
        # Kimi to gen=2 with card C and crashes leaving an abandoned marker on disk.
        current["snap"] = CCSwitchSnapshot(status="ok", active_cards={"kimi": card_b}, db_mtime_us=20)
        orig_fence = state.leases.fence_bindings
        injected = {"done": False}

        def inject_concurrent_c_before_fence(providers, *, clear_on_success=True):
            if not injected["done"]:
                injected["done"] = True
                with state.write(notify=False) as tx:
                    provider_bindings.bump_binding_generation(
                        tx, "kimi", observed_us=30, cc_card_fp=card_c.card_fp,
                        cc_db_mtime_us=30, billing_model="subscription",
                    )
                with orig_fence(["kimi"], clear_on_success=False):
                    pass
            return orig_fence(providers, clear_on_success=clear_on_success)

        monkeypatch.setattr(state.leases, "fence_bindings", inject_concurrent_c_before_fence)
        res = provider_bindings._scan_cc_switch_transitions(state, overflow=False)
        assert injected["done"] is True
        assert res.changed is True
        assert res.retry == "state"
        assert not state.leases.pending_bindings(EXECUTOR_PROVIDERS)
        with state.read() as db:
            saved = provider_bindings.read_binding_state(db, "kimi")
            assert saved.binding_generation == 3
            assert saved.last_cc_card_fp == card_c.card_fp


def test_usage_collector_retires_on_stale_generation_and_preserves_cas_skip(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as state:
        with closing(sqlite3.connect(state.db_path)) as newer_db:
            newer_db.execute("CREATE INDEX future_perf_idx ON usage_ledger(kind)")
            newer_db.commit()

        wake = Event()
        stopped = Event()
        collector = Collector(state, wake, stopped)
        calls = 0
        orig_scan = collector.scan_once

        def counting_scan():
            nonlocal calls
            calls += 1
            return orig_scan()

        monkeypatch.setattr(collector, "scan_once", counting_scan)
        collector._run()
        assert calls == 1

    # Per-row CAS ModeBError("stale") inside collect_original is skipped, while StaleGenerationError re-raises.
    root2 = tmp_path / "state2"
    with ModeBState.initialize(root2) as state2:
        fake_row = {"task_id": "t1", "operation_id": "o1", "provider": "kimi", "turn_id": "b1", "stream": "s1"}

        class FakeCursor:
            def __init__(self, rows):
                self._rows = rows

            def fetchall(self):
                return self._rows

            def fetchone(self):
                return (None,)

        class FakeDB:
            def execute(self, sql, params=()):
                if "FROM usage_ledger l" in sql:
                    return FakeCursor([fake_row])
                return FakeCursor([])

        class FakeState:
            leases = state2.leases

            def read(self):
                return nullcontext(FakeDB())

        monkeypatch.setattr(usage_modeb, "collect_original", lambda *a, **kw: (_ for _ in ()).throw(
            ModeBError("stale", "Task epoch or revision changed")
        ))
        assert usage_modeb.scan_due(FakeState()) == 0.25

        monkeypatch.setattr(usage_modeb, "collect_original", lambda *a, **kw: (_ for _ in ()).throw(
            StaleGenerationError("stale", "Mode B generation changed")
        ))
        with pytest.raises(StaleGenerationError):
            usage_modeb.scan_due(FakeState())

    # MaintenancePendingError backs off instead of exiting.
    stopped3 = Event()
    waits = []

    class RecordingWake:
        def clear(self):
            pass

        def wait(self, timeout=None):
            waits.append(timeout)
            stopped3.set()

    collector3 = Collector(object(), RecordingWake(), stopped3)
    monkeypatch.setattr(collector3, "scan_once", lambda: (_ for _ in ()).throw(
        MaintenancePendingError("Mode B state maintenance is pending")
    ))
    collector3._run()
    assert waits == [2.0]


def test_codex_observer_retires_and_maintenance_backoff_overrides_leased(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as state:
        with closing(sqlite3.connect(state.db_path)) as newer_db:
            newer_db.execute("CREATE INDEX future_perf_idx ON usage_ledger(kind)")
            newer_db.commit()

        # 1) Codex Observer exits cleanly on StaleGenerationError without spinning at POLL_SECONDS.
        obs = modeb_codex.Observer(state, settings={}, notify=False)
        calls = 0

        def fake_recover(st, *, leased=None):
            nonlocal calls
            calls += 1
            with st.read():
                pass

        monkeypatch.setattr(modeb_codex, "recover_ends", fake_recover)
        obs._run()
        assert calls == 1

        # 2) MaintenancePendingError backs off to MAINTENANCE_POLL_SECONDS even if leased is non-empty!
        obs2 = modeb_codex.Observer(state, settings={}, notify=False)
        waits = []

        def recover_then_maintenance(st, *, leased=None):
            if leased is not None:
                leased.append("held-task")
            raise MaintenancePendingError("Mode B state maintenance is pending")

        monkeypatch.setattr(modeb_codex, "recover_ends", recover_then_maintenance)
        orig_wait = obs2._wake.wait

        def record_wait(timeout=None):
            waits.append(timeout)
            obs2._stop.set()
            return orig_wait(0)

        monkeypatch.setattr(obs2._wake, "wait", record_wait)
        obs2._run()
        assert waits == [modeb_codex.MAINTENANCE_POLL_SECONDS]


def test_changes_subscribe_initial_terminal_and_init_errors_never_deadlock(tmp_path, monkeypatch):
    # Run the deadlock-prone subscribe paths in an isolated child process with a hard join timeout
    # so any regression in Changes.subscribe() lock discipline cannot hang test teardown either.
    import subprocess
    import sys

    probe_code = """
from contextlib import closing, contextmanager
import sqlite3
from pathlib import Path
from chancery.state import changes as state_changes
from chancery.state.modeb_store import ModeBState

base = Path(__import__("sys").argv[1])

# 1) Schema upgrade before first subscribe()
r1 = base / "s1"
with ModeBState.initialize(r1) as s1:
    with closing(sqlite3.connect(s1.db_path)) as db:
        db.execute("CREATE INDEX future_initial_idx ON usage_ledger(kind)")
        db.commit()
    unsub = s1.changes.subscribe(lambda: None)
    unsub()
    assert s1.changes._retired is True and s1.changes._stop is None and s1.changes.backend == "inactive"

# 2) WakePipe init failure
r2 = base / "s2"
orig_wp = state_changes.WakePipe
state_changes.WakePipe = lambda: (_ for _ in ()).throw(OSError("pipe failed"))
try:
    with ModeBState.initialize(r2) as s2:
        try:
            s2.changes.subscribe(lambda: None)
            raise AssertionError("expected OSError")
        except OSError:
            pass
        assert s2.changes._endpoint is None and s2.changes._db is None and s2.changes.backend == "inactive"
finally:
    state_changes.WakePipe = orig_wp

# 3) Thread.start() failure
r3 = base / "s3"
orig_thread = state_changes.Thread
class BrokenThread:
    def __init__(self, *a, **kw): pass
    def start(self): raise RuntimeError("thread start failed")
state_changes.Thread = BrokenThread
try:
    with ModeBState.initialize(r3) as s3:
        try:
            s3.changes.subscribe(lambda: None)
            raise AssertionError("expected RuntimeError")
        except RuntimeError:
            pass
        assert s3.changes._stop is None and s3.changes._endpoint is None and s3.changes._db is None
finally:
    state_changes.Thread = orig_thread
"""
    proc = subprocess.run(
        [sys.executable, "-c", probe_code, str(tmp_path)],
        capture_output=True, text=True, timeout=10.0,
    )
    assert proc.returncode == 0, f"deadlock probe failed:\nstdout={proc.stdout}\nstderr={proc.stderr}"

    # 4) Deterministic race: failed subscriber A paused between detachment and cleanup MUST NOT close subscriber B's DB!
    root4 = tmp_path / "state4"
    with ModeBState.initialize(root4) as state4:
        a_detached = Event()
        allow_a_cleanup = Event()
        orig_thread = state_changes.Thread
        orig_close_detached = state_changes.Changes._close_detached
        attempts = {"n": 0}

        class FailOnceThread:
            def __init__(self, *args, **kwargs):
                attempts["n"] += 1
                self._fail = attempts["n"] == 1
                self._real = None if self._fail else orig_thread(*args, **kwargs)

            def start(self):
                if self._fail:
                    raise RuntimeError("subscriber A thread start failed")
                self._real.start()

            def is_alive(self):
                return False if self._real is None else self._real.is_alive()

            def join(self, timeout=None):
                if self._real is not None:
                    self._real.join(timeout)

        def paused_close_detached(sock, fifo, endpoint, stop=None, db=None):
            a_detached.set()
            assert allow_a_cleanup.wait(timeout=3.0)
            orig_close_detached(sock, fifo, endpoint, stop, db)

        monkeypatch.setattr(state_changes, "Thread", FailOnceThread)
        monkeypatch.setattr(state_changes.Changes, "_close_detached", staticmethod(paused_close_detached))

        a_errors = []

        def run_a():
            try:
                state4.changes.subscribe(lambda: None)
            except BaseException as exc:
                a_errors.append(exc)

        ta = Thread(target=run_a, daemon=True)
        ta.start()
        assert a_detached.wait(timeout=2.0)

        # Subscriber B subscribes while A is paused right before cleanup!
        monkeypatch.setattr(state_changes.Changes, "_close_detached", staticmethod(orig_close_detached))
        unsub_b = state4.changes.subscribe(lambda: None)
        b_db = state4.changes._db
        assert b_db is not None

        # Now let A finish closing its detached resources; B's DB connection must remain intact and usable!
        allow_a_cleanup.set()
        ta.join(timeout=2.0)
        assert not ta.is_alive()
        assert len(a_errors) == 1 and isinstance(a_errors[0], RuntimeError)
        assert state4.changes._db is b_db
        assert isinstance(state4.changes._data_version(), int)
        unsub_b()


def test_changes_listener_detects_real_schema_upgrade_and_retires_cleanly(tmp_path, monkeypatch):
    root = tmp_path / "state"
    monkeypatch.setattr(state_changes, "REVISION_RECHECK", 0.05)
    with ModeBState.initialize(root) as state:
        hits = []
        unsub = state.changes.subscribe(lambda: hits.append(True))
        try:
            thread = state.changes._thread
            assert thread is not None and thread.is_alive()
            assert state.changes._retired is False

            # Real second connection adds an unknown index — Changes._data_version() must detect it!
            with closing(sqlite3.connect(state.db_path)) as newer_db:
                newer_db.execute("CREATE INDEX future_changes_idx ON usage_ledger(kind)")
                newer_db.commit()

            thread.join(timeout=2.0)
            assert not thread.is_alive()
            assert state.changes._retired is True
            assert state.changes._thread is None
            assert state.changes._stop is None
            assert state.changes.backend == "inactive"

            # Subsequent subscribe on retired listener must not hang onto a dead thread.
            late_unsub = state.changes.subscribe(lambda: None)
            late_unsub()
            assert state.changes._thread is None
        finally:
            unsub()


def test_mcp_sample_native_and_controller_cleanup_survive_terminal_and_busy_errors(tmp_path, monkeypatch):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as state:
        service = ModeBTaskService(state, {})
        try:
            service._writer_exit_scans_enabled = True
            service._writer_exit_scan_ns = 0

            # Transient StateBusy & MaintenancePendingError keep scanning enabled without escaping sample_native().
            for exc in (StateBusy("busy"), MaintenancePendingError("maintenance")):
                monkeypatch.setattr(service, "_recheck_exited_writers", lambda e=exc: (_ for _ in ()).throw(e))
                due = service.sample_native(10_000_000_000)
                assert due == 12_000_000_000
                assert service._writer_exit_scans_enabled is True
                service._writer_exit_scan_ns = 0

            # Terminal StaleGenerationError disables further DB scans cleanly without crashing mcp-observe.
            monkeypatch.setattr(
                service,
                "_recheck_exited_writers",
                lambda: (_ for _ in ()).throw(StaleGenerationError("stale", "Mode B generation changed")),
            )
            assert service.sample_native(20_000_000_000) is None
            assert service._writer_exit_scans_enabled is False

            # released() tolerates StaleGenerationError during post-EOF DB check and always wakes listeners.
            changed_hits = []
            monkeypatch.setattr(service, "changed", lambda: changed_hits.append(True))
            monkeypatch.setattr(
                state,
                "read",
                lambda: (_ for _ in ()).throw(StaleGenerationError("stale", "Mode B generation changed")),
            )
            fake_controller = SimpleNamespace(
                task_id="task-1",
                provider="codex",
                current=SimpleNamespace(turn_id="turn-1"),
                native=SimpleNamespace(_eof=True),
                epoch=1,
            )
            service._controllers["task-1"] = fake_controller
            service.released(fake_controller)
            assert "task-1" not in service._controllers
            assert changed_hits == [True]
        finally:
            service.close()

    # Real ModeBController._run() finally block still closes _acp_answer and fails pending futures if released() raises.
    closed_acp = []
    jobs: Queue = Queue()
    fut: Future = Future()
    jobs.put((lambda: None, fut))
    ctrl = ModeBController.__new__(ModeBController)
    ctrl.stopping = Event()
    ctrl.stopping.set()
    ctrl.native = None
    ctrl._codex_pending_answer = None
    ctrl._flush_codex_observation = lambda force=True: None
    ctrl.stop = lambda: None
    ctrl.lease = SimpleNamespace(close=lambda: None)
    ctrl.claim = SimpleNamespace(close=lambda: None)
    ctrl.service = SimpleNamespace(released=lambda _c: (_ for _ in ()).throw(RuntimeError("unexpected release failure")))
    ctrl._acp_answer = SimpleNamespace(close=lambda: closed_acp.append(True))
    ctrl.jobs = jobs
    with pytest.raises(RuntimeError, match="unexpected release failure"):
        ModeBController._run(ctrl)
    assert closed_acp == [True]
    assert fut.done() and isinstance(fut.exception(), ToolError) and fut.exception().code == "owner_unavailable"


def test_audit_publication_busy_and_quota_watch_transient_backoff(tmp_path, monkeypatch):
    # 1) _publication_busy treats StateBusy and MaintenancePendingError as retryable, never StaleGenerationError.
    assert modeb_audit._publication_busy(StateBusy("busy")) is True
    assert modeb_audit._publication_busy(MaintenancePendingError("maintenance")) is True
    assert modeb_audit._publication_busy(ModeBError("busy", "writer busy")) is True
    assert modeb_audit._publication_busy(StaleGenerationError("stale", "Mode B generation changed")) is False
    assert modeb_audit._publication_busy(StateClosedError("closed")) is False

    # 2) quota_cli._watch backs off on transient StateBusy/MaintenancePendingError and exits 0 on terminal error.
    root = tmp_path / "state"
    with ModeBState.initialize(root) as state:
        policy_path = root / "policy.toml"
        policy_path.write_bytes(INITIAL_POLICY)
        policy_path.chmod(0o600)

        attempts = []
        sleeps = []

        class FakeService:
            def allowed(self, policy, name):
                return True

            def route_key(self, name):
                return name

            def watch_refresh(self, provider, *, expected=None):
                return None

            def stop(self):
                pass

        def flaky_policy_read(_state):
            attempts.append(len(attempts) + 1)
            if len(attempts) == 1:
                raise StateBusy("Mode B state is busy")
            if len(attempts) == 2:
                raise MaintenancePendingError("Mode B state maintenance is pending")
            if len(attempts) == 3:
                raise ModeBError("busy", "Mode B local writer is busy")
            if len(attempts) == 4:
                raise _busy_sqlite_error()
            raise StaleGenerationError("stale", "Mode B generation changed")

        monkeypatch.setattr(quota_cli, "policy_read", flaky_policy_read)
        monkeypatch.setattr(quota_cli, "sleep", lambda seconds: sleeps.append(seconds))
        rc = quota_cli._watch(FakeService(), ("codex",), state, interval=5.0, max_rounds=1)
        assert rc == 0
        assert attempts == [1, 2, 3, 4, 5]
        assert sleeps == [2.0, 2.0, 2.0, 2.0]


def test_control_refresh_quota_recovers_abandoned_fence_and_preserves_readonly_tree(tmp_path, capsys, monkeypatch):
    root = tmp_path / "state"
    with ModeBState.initialize(root) as state:
        policy_path = root / "policy.toml"
        policy_path.write_bytes(INITIAL_POLICY)
        policy_path.chmod(0o600)
        # Plant an abandoned (unlocked) binding fence for codex.
        with state.leases.fence_bindings(["codex"], clear_on_success=False):
            pass
        assert state.leases.pending_bindings(["codex"]) == {"codex"}
        expected_gen = state.generation

    monkeypatch.setattr(
        provider_bindings,
        "probe_live_cc_switch",
        lambda *a, **kw: CCSwitchSnapshot(status="not_installed"),
    )
    monkeypatch.setattr(
        control,
        "probe_live_cc_switch",
        lambda *a, **kw: CCSwitchSnapshot(status="not_installed"),
    )
    monkeypatch.setattr(control, "_observe", lambda *a, **kw: None)

    # 1) Passive `chancery control --json` leaves the entire state root tree byte-for-byte unchanged.
    tree_before = _tree_snapshot(root)
    rc = cli_main(["control", "--state-dir", str(root), "--json"])
    assert rc == 0
    passive = json.loads(capsys.readouterr().out)
    assert passive["provider_bindings"]["codex"]["conflict_reason"] == "binding_transition_pending"
    assert _tree_snapshot(root) == tree_before

    with ModeBState.open(root) as state:
        assert state.leases.pending_bindings(["codex"]) == {"codex"}
        with state.read() as db:
            gen_before = provider_bindings.read_binding_state(db, "codex").binding_generation

    # 2) ModeBState.open(expected_generation=...) rejects mismatched generation BEFORE leases.reap().
    reap_called = []
    wrong_gen = modeb_schema.GenerationIdentity(
        expected_gen.format,
        "different-root-id",
        expected_gen.state_root_id,
        expected_gen.install_epoch + 1,
        expected_gen.lock_dev,
        expected_gen.lock_ino,
        expected_gen.schema_digest,
    )
    monkeypatch.setattr(LeaseRegistry, "reap", lambda self: reap_called.append(True))
    with pytest.raises(StaleGenerationError):
        ModeBState.open(root, expected_generation=wrong_gen)
    assert reap_called == []

    # QuotaService._policy_scope also checks expected_generation before leases.reap().
    from chancery.agents.quota_service import QuotaService
    from chancery.policy.selection import RouteBinding

    qs = QuotaService({"codex": object()}, RouteBinding(), cache_target=(root, wrong_gen))
    with pytest.raises(ToolError) as qs_exc:
        with qs._policy_scope("codex", True):
            pass
    assert qs_exc.value.details.get("reason") == "route_mismatch"
    assert reap_called == []
    monkeypatch.undo()

    monkeypatch.setattr(
        provider_bindings,
        "probe_live_cc_switch",
        lambda *a, **kw: CCSwitchSnapshot(status="not_installed"),
    )
    monkeypatch.setattr(
        control,
        "probe_live_cc_switch",
        lambda *a, **kw: CCSwitchSnapshot(status="not_installed"),
    )
    monkeypatch.setattr(control, "_observe", lambda *a, **kw: None)

    # 3) Explicit `--refresh-quota codex` recovers ONLY unlocked abandoned fences and bumps generation.
    with ModeBState.open(root) as live_owner:
        with live_owner.leases.fence_bindings(["kimi"], clear_on_success=False):
            kimi_marker = _binding_marker(live_owner.leases.directory, live_owner.leases._generation_tag, "kimi")
            kimi_inode = kimi_marker.lstat().st_ino
            rc = cli_main(["control", "--state-dir", str(root), "--refresh-quota", "codex", "--json"])
            assert rc == 0
            refreshed = json.loads(capsys.readouterr().out)
            assert refreshed["provider_bindings"]["codex"]["conflict_reason"] is None
            assert refreshed["provider_bindings"]["kimi"]["conflict_reason"] == "binding_transition_pending"
            assert kimi_marker.exists() and kimi_marker.lstat().st_ino == kimi_inode
            assert live_owner.leases.pending_bindings(EXECUTOR_PROVIDERS) == {"kimi"}

    with ModeBState.open(root) as state:
        with state.read() as db:
            assert provider_bindings.read_binding_state(db, "codex").binding_generation > gen_before
