"""Exercise production writes, cold cuts, maintenance and a full 28-day history."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime
import json
import sqlite3
from statistics import median
from time import perf_counter

import pytest

from chancery.agents import quota_cache, quota_history as history
from chancery.agents.quota import QuotaResult, parse_codex_quota
from chancery.agents.quota_service import QuotaService, _RouteKey
from chancery.agents.quota_signals import Point
from chancery.api.modeb_info import quota_projections
from chancery.policy.config import parse_policy
from chancery.policy.selection import RouteBinding
from chancery.policy.store import inspect_policy_state, publish_policy, read_file
from chancery.state.generation import open_state
from chancery.state.modeb_schema import dump_json, install_modeb_schema, validate_modeb_schema, write_meta
from chancery.usage.capacity import calibration, local_tasks
from tests.contract.test_control import _control, _refresh
from tests.contract.test_modeb_cutover import cli, tree
from tests.contract.test_policy_impact import _publish
from tests.contract.test_quota_interfaces import _codex, _wire
from tests.contract.test_quota_shared import _routes
from tests.contract.test_quota_signal_replay import _record, NOW
from tests.unit.test_w3b_capacity import POLICY, _batch, _run, NOW as METER_NOW


BASE = 1800000000 // history.PAGE * history.PAGE
KEY = _RouteKey("codex", RouteBinding("primary"), "local", "", (), ("binary", "id"))


def stamp(at):
    return datetime.fromtimestamp(at, UTC)


def snapshot(at, left=70):
    return parse_codex_quota({"rateLimits": {"primary": {"remainingPercent": left,
                              "windowDurationMins": 300, "resetsAt": at + 1000},
                              "secondary": None, "planType": "pro"}}, stamp(at).isoformat())


def read(db, at, policy=None, key=KEY):
    return history.read(db, "codex", quota_cache.cache_key(key), history.binding_id(policy, key), stamp(at))


def rows(db, prefix):
    return dict(db.execute("SELECT k,value FROM state_meta WHERE ns='inventory' AND k GLOB ? ORDER BY k",
                           ("probe/" + prefix + "-*",)))


def test_legacy_roundtrip_and_directed_only(default_lab, monkeypatch):
    lab = default_lab
    routes = _routes(lab, _codex(lab))
    with open_state(lab.root) as state:
        def service():
            return QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                                utc_clock=lambda: stamp(BASE))

        caller = service()
        key = caller.route_key("codex")
        monkeypatch.setattr(caller, "_probe", lambda *_: QuotaResult(reason="timeout"))
        caller.refresh("codex")
        service().catalog_quota(key, lambda: QuotaResult(snapshot(BASE)), float("inf"))
        with state.read() as db:
            assert not rows(db, "qhead") and not rows(db, "qhist")
        quota_cache.merge(state, key, snapshot(BASE))
        with state.read() as db:
            raw, = rows(db, "quota").values()
            assert "pro" not in raw and "observed_plan" not in raw
            assert quota_cache.load(db, key).snapshot.observed_plan is None
            assert read(db, BASE, key=key).plan == "pro"


def test_retention_concurrent_refresh_and_eviction(tmp_path):
    with open_state(tmp_path / "root") as state:
        def write(at):
            quota_cache.merge(state, KEY, snapshot(at), clock=lambda: stamp(BASE + history.RETENTION))

        with ThreadPoolExecutor(max_workers=2) as executor:
            list(executor.map(write, [BASE, BASE + 1, BASE + 2]))
        with state.read() as db:
            view = read(db, BASE + 2)
            assert len(view.samples) == 1 and view.latest.us == (BASE + 2) * history.US
            original = rows(db, "qhist")
        for page in range(1, 112):
            write(BASE + page * history.PAGE)
        with state.read() as db:
            assert len(rows(db, "qhist")) == 112 and original.items() <= rows(db, "qhist").items()
        last = BASE + history.RETENTION
        write(last)
        write(BASE)
        with state.read() as db:
            assert original.items() <= rows(db, "qhist").items()
            view = read(db, last)
            assert len(view.samples) == 113 and view.latest.us == last * history.US
        write(last + history.PAGE + 1)
        with state.read() as db:
            assert not original.keys() & rows(db, "qhist").keys()
            assert len(rows(db, "qhist")) == 113
        last += history.PAGE + 1
        for i in range(8):
            quota_cache.merge(state, replace(KEY, entry_id=str(i)), snapshot(last + i + 1))
        with state.read() as db:
            assert len(rows(db, "qhead")) == len(rows(db, "qhist")) == len(rows(db, "quota")) == 8
            assert not read(db, last + 8).samples


def test_dispute_and_account_replacement(tmp_path):
    policy = parse_policy(POLICY)
    changed = parse_policy(POLICY.replace(b"local-a", b"local-b"))
    with open_state(tmp_path / "root") as state:
        quota_cache.merge(state, KEY, snapshot(BASE), policy=policy)
        with state.read() as db:
            assert read(db, BASE, changed).diagnostic == "binding_changed"
        quota_cache.merge(state, KEY, snapshot(BASE + 300), policy=changed)
        with state.read() as db:
            view = read(db, BASE + 300, changed)
            assert len(view.samples) == 1 and view.latest.generation == 2
        quota_cache.merge(state, KEY, snapshot(BASE + 300, 40), policy=changed)
        with state.read() as db:
            assert read(db, BASE + 300, changed).diagnostic == "conflict"


@pytest.mark.parametrize("prefix", ["qhead", "qhist"])
def test_malformed_optional_history_is_unavailable_and_cold(tmp_path, prefix):
    root = tmp_path / "root"
    with open_state(root) as state:
        quota_cache.merge(state, KEY, snapshot(BASE))
        with state.write() as tx:
            key, = rows(tx._db, prefix)
            tx.put_meta("inventory", key, {"v": 1, "settings": {"samples": "[not JSON"}})
    before = tree(root)
    assert not any(name.endswith(("-wal", "-shm")) for name in before)
    result = inspect_policy_state(root, lambda _, db: read(db, BASE))
    assert not result.samples and result.diagnostic == "malformed_history"
    assert tree(root) == before


def test_verified_archive_preserves_history_but_restarts_generation(tmp_path, capsys):
    root, restored = tmp_path / "root", tmp_path / "restored"
    with open_state(root) as state:
        quota_cache.merge(state, KEY, snapshot(BASE))
        with state.read() as db:
            original = rows(db, "qhist")
    archive = cli(capsys, "state", "backup", "--state-dir", root)["backup"]
    assert cli(capsys, "state", "verify", "--backup", archive)["orchestration"]["status"] == "verified"
    cli(capsys, "state", "restore", "--state-dir", restored, "--backup", archive)
    with open_state(restored) as state:
        with state.read() as db:
            assert rows(db, "qhist") == original
            assert read(db, BASE).diagnostic == "binding_changed"
        quota_cache.merge(state, KEY, snapshot(BASE + 300))
        with state.read() as db:
            view = read(db, BASE + 300)
            assert view.latest.epoch == view.latest.generation == 2
            assert view.samples == (view.latest,)
            record, = rows(db, "qhist").values()
            assert len(history.decode_page("codex", BASE, json.loads(record))) == 2


def test_full_ledger_pagination_and_persisted_tier(tmp_path, monkeypatch):
    with open_state(tmp_path / "root") as state:
        for i in range(257):
            _record(state, tmp_path, f"sample-{i}", i * 10, {"total": 9})
        _record(state, tmp_path, "more", 3000, {"total": 2}, parent="sample-0")
        _record(state, tmp_path, "pending", 3100, {"total": 1}, scan="pending")
        with state.write() as tx:
            tx._db.execute("""UPDATE operation SET selection=json_set(selection,
                           '$.settings.capability.task_tier','review')""")
        with state.read() as db:
            result, exclusions = calibration(db, {"quota_pools": []}, {}, {"kimi"}, "default", stamp(NOW))
            row, = result
            assert row["local_task_count"] == 257 and exclusions == {"kimi": 1}
            assert row["service_tier"] == "normal" and row["task_tier"] == "review"
            assert row["basis"] == "shared_unattributed" and not row["estimated_remaining_tasks"]
            monkeypatch.setattr("chancery.usage.capacity._TASK_LIMIT", 256)
            assert calibration(db, {"quota_pools": []}, {}, {"kimi"}, "default", stamp(NOW)) == (
                [], {"task_limit": 1})


def test_real_entries_and_cold_read(default_lab):
    lab = default_lab
    _publish(lab.root, POLICY)
    program = _codex(lab)
    program.write_text(program.read_text().replace('"planType": PRIVATE', '"planType": "pro"'))
    flags = ("--codex-binary", program)
    refresh = _refresh(lab, *flags, "--refresh-quota", "codex")
    wire = _wire(program)
    cold = _control(lab, *flags, "--compact")
    assert wire == _wire(program)
    client = lab.serve(*flags, client_name="claude-code")
    info = client.call("info", section="quota", provider="codex", refresh=False)
    assert client.close() == 0
    done = lab.cli("quota", "--json", "--compact", "--state-dir", lab.root, "--provider", "codex", *flags)
    assert done.returncode == 0, done.stderr
    for result in (refresh, cold, info, json.loads(done.stdout)):
        assert result.keys() >= {"resources", "capacity_calibration", "allocation_recommendations"}
        subscription, = result["resources"]["subscriptions"]
        assert subscription["plan"]["consistency"] == "compatible_unconfirmed"
        assert subscription["plan"]["source"] == ["configured", "observed"]


def test_validate_full_history_latency(tmp_path):
    # 8 routes x 113 pages x 72 observations x 4 native windows.
    db = sqlite3.connect(tmp_path / "benchmark.sqlite3")
    try:
        install_modeb_schema(db, lock_dev=1, lock_ino=2)
        for page in range(113):
            start = BASE + page * history.PAGE
            samples = []
            for at in range(start, start + history.PAGE, 300):
                points = tuple(Point("default", slot, at, 99.123456, at + 18000, 10080, "scheduled")
                               for slot in history.SLOTS["kimi"])
                marks = (("default", at * history.US, "window_changed"),)
                samples.append(history.Sample(at * history.US, 1, 1, ("default",), points, marks))
            record = history.page_record("kimi", start, samples)
            assert len(dump_json(record).encode()) < 65536
            for route in range(8):
                write_meta(db, "inventory", f"probe/qhist-kimi-{route:064x}-{start:012d}", record)
                if page == 112:
                    levels = [[s * history.US, 99123456 + s] for s in range(600, -1, -1)]
                    peaks = {f"default/{slot}": levels for slot in history.SLOTS["kimi"]}
                    head = {"v": 1, "observed_us": samples[-1].us, "settings": {
                        "format": "quota-head/1", "binding": "0" * 64, "install_epoch": 1,
                        "binding_generation": 1, "latest": samples[-1].encode(), "observed_plan": None,
                        "plan_bucket": None, "alerts": {}, "peaks": dump_json(peaks)}}
                    assert history._head("kimi", head) == samples[-1]
                    assert len(dump_json(head).encode()) < 65536
                    write_meta(db, "inventory", f"probe/qhead-kimi-{route:064x}", head)
        db.commit()
        count, size = db.execute("SELECT count(*),sum(length(value)) FROM state_meta WHERE ns='inventory'").fetchone()
        assert count == 912
        timings = []
        for _ in range(5):
            then = perf_counter()
            validate_modeb_schema(db)
            timings.append(round((perf_counter() - then) * 1000, 2))
        print(f"validate_modeb_schema 65088 samples, {size} bytes, median {median(timings)} ms, runs {timings}")
    finally:
        db.close()


def test_binding_changed_during_probe_rejects_publication(default_lab, monkeypatch):
    lab = default_lab
    _publish(lab.root, POLICY)
    routes = _routes(lab, _codex(lab))
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd)

        def probe(*args):
            publish_policy(state, POLICY.replace(b"local-a", b"local-b"),
                           expected_revision=read_file(lab.root).revision, source="policy_edit")
            return QuotaResult(snapshot(BASE))

        monkeypatch.setattr(service, "_probe", probe)
        assert service.refresh("codex") is None
        with state.read() as db:
            assert not any(rows(db, prefix) for prefix in ("quota", "qhead", "qhist"))


def test_retention_partial_page_filters_exact_microsecond_cutoff(tmp_path):
    with open_state(tmp_path / "edge") as state:
        near_end = BASE + history.PAGE - 300
        for at in (BASE, near_end, BASE + 28 * 86400 + 1):
            quota_cache.merge(state, KEY, snapshot(at))
        with state.read() as db:
            assert len(rows(db, "qhist")) == 2
            edge = near_end + 28 * 86400
            assert [s.us for s in read(db, at).samples] == [near_end * history.US, at * history.US]
            assert len(read(db, edge).samples) == 2
            assert len(read(db, edge + 0.000001).samples) == 1


def test_joined_ledger_pages_can_split_operations_and_tasks(tmp_path, monkeypatch):
    with open_state(tmp_path / "ledger") as state:
        for i in range(129):
            _record(state, tmp_path, f"task-{i}", i * 20, {"total": 1})
            if i < 128:
                _record(state, tmp_path, f"follow-{i}", i * 20 + 10, {"total": 1}, parent=f"task-{i}")
        with state.write() as tx:
            tx._db.execute("""
                WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<16)
                INSERT INTO usage_ledger(stream,unit_key,kind,op,source_kind,state,revision,model,native_us,parts,basis)
                SELECT stream,unit_key||'-extra-'||x,kind,op,source_kind,state,revision,model,native_us,parts,basis
                FROM usage_ledger CROSS JOIN n WHERE op<=256 AND (x<=15 OR op=1)
            """)
        with state.read() as db:
            assert db.execute("SELECT COUNT(*) FROM usage_ledger WHERE op<=256").fetchone()[0] == 4097
            tasks, errors = local_tasks(db, {"kimi"}, stamp(NOW))
            assert len(tasks) == 129 and not errors
            assert all(t.end - t.start == 15 * history.US for t in tasks[:-1])
            monkeypatch.setattr("chancery.usage.capacity._ROW_LIMIT", 4097)
            assert local_tasks(db, {"kimi"}, stamp(NOW)) == ([], {"row_limit": 1})


def test_ledger_identifiers_have_distinct_grammars(tmp_path):
    with open_state(tmp_path / "tiers") as state:
        _record(state, tmp_path, "deep", 10, {"total": 100}, provider="codex")
        with state.write() as tx:
            tx._db.execute("""UPDATE operation SET selection=json_set(selection,
                           '$.route_id','region:one', '$.settings.capability.task_tier','review:deep')""")
            tx._db.execute("""UPDATE turn SET config=json_set(config,
                           '$.sections.effective[2].service_tier','priority:one')""")
        with state.read() as db:
            tasks, errors = local_tasks(db, {"codex"}, stamp(NOW))
            assert not errors
            task, = tasks
            assert (task.route, task.service_tier, task.task_tier) == ("region:one", "priority:one", "review:deep")


@pytest.mark.parametrize("reason", ["replenished", "window_changed", "abrupt_drop"])
def test_mid_bucket_break_survives_head_replacement(tmp_path, reason):
    start = METER_NOW - 900
    with open_state(tmp_path / "meter") as state:
        hidden = {"replenished": 90, "window_changed": 79, "abrupt_drop": 55}[reason]
        for offset, left in ((0, 80), (60, hidden), (300, 78), (600, 76), (900, 74)):
            at = start + offset
            reset = METER_NOW + 900 + int(reason == "window_changed" and offset == 60)
            snap = parse_codex_quota({"rateLimits": {
                "primary": {"remainingPercent": left, "windowDurationMins": 300, "resetsAt": reset},
                "secondary": None}}, stamp(at).isoformat())
            quota_cache.merge(state, KEY, snap)
            if offset == 60:
                with state.read() as db:
                    early = read(db, at)
                    assert len(early.samples) == 1 and early.latest.breaks[0][-1] == reason
    view = inspect_policy_state(tmp_path / "meter", lambda _, db: read(db, METER_NOW))
    assert len(view.samples) == 4 and view.samples[1].breaks
    _, tasks = _batch([2, 2, 2])
    row = _run(view, tasks)
    assert row["sample_count"] == 2 and row["estimated_remaining_tasks"] is None
    assert _run(view, tasks[:1])["basis"] == "shared_unattributed"


@pytest.mark.parametrize("highest", [1, 2])
def test_missing_head_recovers_maximum_generation_and_isolates_old_account(tmp_path, highest):
    policy = parse_policy(POLICY)
    second = parse_policy(POLICY.replace(b"local-a", b"local-b"))
    with open_state(tmp_path / "orphan") as state:
        if highest == 2:
            quota_cache.merge(state, KEY, snapshot(BASE), policy=policy)
        quota_cache.merge(state, KEY, snapshot(BASE + history.PAGE), policy=second)
        with state.write() as tx:
            head, = rows(tx._db, "qhead")
            tx.delete_meta("inventory", head)
        at = BASE + history.PAGE + 300
        with state.read() as db:
            assert read(db, at, policy).diagnostic == "malformed_history"
        result = quota_cache.merge(state, KEY, snapshot(at), policy=policy)
        assert len(result.history["default", "primary"].points) == 1
        with state.read() as db:
            data = read(db, at, policy)
            assert data.latest.generation == highest + 1 and data.samples == (data.latest,)
            assert data.latest.breaks == (("default", at * history.US, "binding_changed"),)
            assert read(db, at, second).diagnostic == "binding_changed"


@pytest.mark.parametrize("change", ["catalog", "account"])
def test_quota_projection_cannot_reuse_another_observations_binding(default_lab, change):
    lab = default_lab
    raw = POLICY.replace(b"pro_200", b"pro")
    _publish(lab.root, raw)
    policy = parse_policy(raw)
    now = BASE + 60
    routes = _routes(lab, _codex(lab))
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now))
        key = service.route_key("codex")
        quota_cache.merge(state, key, snapshot(BASE, 85), policy=policy)

        def project():
            with state.read() as db:
                report = service.read(policy, {}, ("codex",), db=db)
                return report["codex"], quota_projections(db, service, policy, report, {})

        _, before = project()
        assert before["resources"]["subscriptions"][0]["plan"]["consistency"] == "confirmed"
        assert before["allocation_recommendations"][0]["action"] == "prefer_for_eligible_work"
        if change == "catalog":
            newer = replace(snapshot(now, 80), observed_plan="plus")
            assert service.catalog_quota(key, lambda: QuotaResult(newer), float("inf"))
        else:
            policy = parse_policy(raw.replace(b"local-a", b"local-b"))
        quota, after = project()
        if change == "catalog":
            assert quota["groups"][0]["windows"][0]["remaining_percent"] == 80
        else:
            # The old account remains intact on disk, never in the new account's report.
            with state.read() as db:
                assert quota_cache.load(db, key).snapshot.groups[0].windows[0].remaining_percent == 85
            assert quota["freshness"] == "unobserved" and not quota["groups"]
        sub, = after["resources"]["subscriptions"]
        pool, = after["resources"]["quota_pools"]
        assert sub["binding_state"] == pool["binding_state"] == "unbound"
        assert sub["plan"]["observed"] is None and not pool["windows"]
        assert pool["diagnostic"] == ("snapshot_mismatch" if change == "catalog" else "binding_changed")
        if change == "catalog":
            assert after["allocation_recommendations"][0]["action"] != "prefer_for_eligible_work"
        else:
            assert after["allocation_recommendations"] == []


@pytest.mark.parametrize("shift,reason", [(0, "conflict"), (-1, "clock_reversed")])
def test_dispute_marker_survives_next_accepted_refresh(tmp_path, shift, reason):
    with open_state(tmp_path / "disputed") as state:
        quota_cache.merge(state, KEY, snapshot(BASE))
        quota_cache.merge(state, KEY, snapshot(BASE + shift, 55), clock=lambda: stamp(BASE + shift))
        with state.read() as db:
            assert read(db, BASE).diagnostic == reason
        after = snapshot(BASE + 60)
        quota_cache.merge(state, KEY, after)
        quota_cache.merge(state, KEY, replace(after, observed_at=stamp(BASE + 300).isoformat()))
        with state.read() as db:
            view = read(db, BASE + 300)
            assert view.samples == (view.latest,)
            assert view.latest.generation == 2
            assert view.latest.breaks == (("default", (BASE + 60) * history.US, reason),)


def test_ledger_limit_precedes_sort_and_bounds_vm_work(tmp_path):
    from chancery.usage import capacity

    with open_state(tmp_path / "large") as state:
        _record(state, tmp_path, "large", 0, {"total": 1})
        with state.read() as db:
            memory = sqlite3.connect(":memory:")
            db.backup(memory)
    costs = []
    try:
        for offset in (0, 70000):
            memory.execute("""
                WITH RECURSIVE n(x) AS (VALUES(?) UNION ALL SELECT x+1 FROM n WHERE x<?)
                INSERT INTO usage_ledger(stream,unit_key,kind,op,source_kind,state,revision,model,native_us,parts,basis)
                SELECT stream,'extra-'||x,kind,op,source_kind,state,revision,model,native_us,parts,basis
                FROM usage_ledger CROSS JOIN n WHERE id=1
            """, (offset + 1, offset + 70000))
            keys = (0, capacity._PAGE)
            params = (1, capacity._ROW_LIMIT + 1)
            plan = [r[-1] for sql, args in ((capacity._TASK_KEYS, keys), (capacity._QUERY, params))
                    for r in memory.execute("EXPLAIN QUERY PLAN " + sql, args)]
            assert memory.execute("SELECT count(*) FROM usage_ledger").fetchone()[0] == offset + 70001
            assert not any("TEMP B-TREE" in line for line in plan)
            assert all(any(index in line for line in plan) for index in ("operation_history", "usage_op"))
            steps = 0

            def tick():
                nonlocal steps
                steps += 1000
                return 0

            memory.set_progress_handler(tick, 1000)
            assert memory.execute(capacity._TASK_KEYS, keys).fetchall() == [(1, (NOW - 3600) * history.US)]
            cursor = memory.execute(capacity._QUERY, params)
            before = steps
            assert len(cursor.fetchmany(4096)) == 4096
            first = steps
            assert sum(1 for _ in cursor) == 65537 - 4096
            memory.set_progress_handler(None, 0)
            costs.append((before, first, steps))
            print(offset + 70001, costs[-1], plan)
            assert local_tasks(memory, {"kimi"}, stamp(NOW)) == ([], {"row_limit": 1})
    finally:
        memory.close()
    assert all(a < 1000 for a, _, _ in costs)
    assert all(abs(a - b) <= 1000 for a, b in zip(*costs))


def test_abrupt_drop_across_two_compressed_buckets(tmp_path):
    from chancery.usage.capacity import ExclusiveInterval, calibrate
    from tests.unit.test_w3b_capacity import BINDING

    start = METER_NOW - 900
    root = tmp_path / "meter"
    for offset, left in ((0, 90), (60, 85), (300, 80), (590, 70), (601, 70), (901, 68)):
        snap = parse_codex_quota({"rateLimits": {
            "primary": {"remainingPercent": left, "windowDurationMins": 300, "resetsAt": METER_NOW + 900},
            "secondary": None}}, stamp(start + offset).isoformat())
        with open_state(root) as state:
            result = quota_cache.merge(state, KEY, snap)
            if offset == 590:
                assert result.history["default", "primary"].reason == "abrupt_drop"
    view = inspect_policy_state(root, lambda _, db: read(db, start + 901))
    times = [s.us for s in view.samples]
    assert times == [(start + offset) * history.US for offset in (0, 300, 601, 901)]
    _, tasks = _batch([10, 10, 2])
    proofs = tuple(ExclusiveInterval(BINDING, "meter", "verified", a, b, b, True)
                   for a, b in zip(times, times[1:]))
    row = calibrate(BINDING, view, tasks, stamp(start + 901), proofs=proofs, issuers=("meter",))
    assert row["sample_count"] == 2 and row["estimated_remaining_tasks"] is None, row
    assert row["excluded"] == {"abrupt_drop": 1}
    assert view.latest.breaks == (("default", (start + 590) * history.US, "abrupt_drop"),)


def test_missing_plan_preserves_conflict_and_separates_account_tasks(default_lab):
    lab = default_lab
    policy = parse_policy(POLICY.replace(b"pro_200", b"pro"))
    now = NOW - 900
    routes = _routes(lab, _codex(lab))
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now))
        key = service.route_key("codex")
        for index, plan in enumerate(("plus", None, "pro")):
            now += 300
            snap = replace(snapshot(now, 85), observed_plan=plan, plan_bucket="rateLimits" if plan else None)
            quota_cache.merge(state, key, snap, policy=policy)
            if index < 2:
                _record(state, lab.cwd, f"old-{index}", now - (NOW - 3600) + 10, {"total": 1}, provider="codex")
            with state.read() as db:
                report = service.read(policy, {}, ("codex",), db=db)
                projection = quota_projections(db, service, policy, report, {})
                view = read(db, now, policy, key)
            sub, = projection["resources"]["subscriptions"]
            if index < 2:
                assert sub["plan"]["consistency"] == sub["binding_state"] == "conflict"
                assert projection["allocation_recommendations"][0]["action"] != "prefer_for_eligible_work"
                assert view.plan == plan and view.last_observed_plan == "plus" and view.latest.generation == 1
        assert view.latest.generation == 2 and view.samples == (view.latest,)
        assert sub["plan"]["consistency"] == "confirmed"
        old, = projection["capacity_calibration"]
        assert old["local_task_count"] == 2 and old["binding_generation"] is None and old["account_scope"] is None


@pytest.mark.parametrize("catalog_first", [False, True])
@pytest.mark.parametrize("plan,left", [("plus", 65), ("plus", 80), ("pro", 65), ("pro", 80)])
def test_same_time_catalog_disagreement_revokes_attribution(default_lab, plan, left, catalog_first):
    lab = default_lab
    raw = POLICY.replace(b"pro_200", b"pro")
    _publish(lab.root, raw)
    policy = parse_policy(raw)
    now, tick = BASE, 0
    routes = _routes(lab, _codex(lab))
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now), monotonic_clock=lambda: tick)
        key = service.route_key("codex")
        catalog = replace(snapshot(now, left), observed_plan=plan)
        if not catalog_first:
            quota_cache.merge(state, key, snapshot(now, 80), policy=policy)
        assert service.catalog_quota(key, lambda: QuotaResult(catalog), float("inf"))
        if catalog_first:
            quota_cache.merge(state, key, snapshot(now, 80), policy=policy)
        for attempt, offset in enumerate((0, 0, 60)):
            now = BASE + offset
            if attempt == 1:
                # Replaying the shared value at the disputed time cannot repair the tie.
                tick += 301
                assert service.catalog_quota(key, lambda: QuotaResult(snapshot(now, 80)), float("inf"))
            if offset:
                quota_cache.merge(state, key, snapshot(now, 80), policy=policy)
            with state.read() as db:
                report = service.read(policy, {}, ("codex",), db=db)
                projection = quota_projections(db, service, policy, report, {})
            sub, = projection["resources"]["subscriptions"]
            pool, = projection["resources"]["quota_pools"]
            action = projection["allocation_recommendations"][0]["action"]
            if not offset and (plan, left) != ("pro", 80):
                assert report["codex"]["diagnostic"] == pool["diagnostic"] == "conflict"
                assert report["codex"]["groups"][0]["windows"][0]["rate_status"] == "conflict"
                assert sub["plan"]["consistency"] != "confirmed" and not pool["windows"]
                assert action != "prefer_for_eligible_work"
            else:
                assert sub["plan"]["consistency"] == "confirmed" and action == "prefer_for_eligible_work"


@pytest.mark.parametrize("elapsed,remaining,expected", [(600, 70, True), (601, 70, False), (601, 65, True)])
def test_peak_expires_only_after_ten_minutes(tmp_path, elapsed, remaining, expected):
    with open_state(tmp_path / "peak") as state:
        for offset, left in ((0, 90), (60, 85), (300, 80), (elapsed, remaining)):
            snap = parse_codex_quota({"rateLimits": {
                "secondary": {"remainingPercent": left, "windowDurationMins": 300, "resetsAt": BASE + 900},
                "primary": None}}, stamp(BASE + offset).isoformat())
            quota_cache.merge(state, KEY, snap)
        with state.read() as db:
            view = read(db, BASE + elapsed)
            assert bool(view.latest.breaks) == expected
            if expected:
                assert view.latest.breaks == (("default", (BASE + elapsed) * history.US, "abrupt_drop"),)


def test_expired_tasks_have_a_physical_scan_budget(tmp_path):
    with open_state(tmp_path / "expired") as state:
        _record(state, tmp_path, "recent", 0, {"total": 1})
        with state.read() as db:
            memory = sqlite3.connect(":memory:")
            db.backup(memory)
    try:
        memory.execute("""
            WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<140000)
            INSERT INTO usage_ledger(stream,unit_key,kind,op,source_kind,state,revision,model,native_us,parts,basis)
            SELECT stream,'extra-'||x,kind,op,source_kind,state,revision,model,native_us,parts,basis
            FROM usage_ledger CROSS JOIN n WHERE id=1
        """)
        costs, expired_costs = [], []
        for count in (0, 70000, 140000):
            if count:
                memory.execute("""
                    WITH RECURSIVE n(x) AS (VALUES(?) UNION ALL SELECT x+1 FROM n WHERE x<?)
                    INSERT INTO task(task_id,provider,workspace,project_key,created_us,startup,head)
                    SELECT 'expired-'||x,'kimi','ws','project',?,'{}','{}' FROM n
                """, (count - 69999, count, (NOW - 29 * 86400) * history.US))
            steps = 0

            def tick():
                nonlocal steps
                steps += 1000
                return 0

            memory.set_progress_handler(tick, 1000)
            result = local_tasks(memory, {"kimi"}, stamp(NOW))
            memory.set_progress_handler(None, 0)
            print("expired tasks", count, "VM instructions", steps, result[1])
            costs.append(steps)
            assert result == ([], {"row_limit": 1})
            if count:
                memory.execute("UPDATE task SET created_us=0 WHERE id=1")
                steps = 0
                memory.set_progress_handler(tick, 1000)
                assert local_tasks(memory, {"kimi"}, stamp(NOW)) == ([], {"task_scan_limit": 1})
                memory.set_progress_handler(None, 0)
                print("all expired VM instructions", steps)
                expired_costs.append(steps)
                memory.execute("UPDATE task SET created_us=? WHERE id=1", ((NOW - 3600) * history.US,))
        assert max(costs) - min(costs) <= 2000
        assert max(expired_costs) < 250000 and max(expired_costs) - min(expired_costs) <= 1000
    finally:
        memory.close()


def _admission(report, now):
    from chancery.policy import gate

    candidate = gate.candidate("codex", None, None, report, {}, None, now=now)
    result = gate.evaluate_capability_gate(parse_policy(b"schema=1").capabilities, [candidate], gate.SelectionRequest())
    return result.status, candidate.effective_blocker()


@pytest.mark.parametrize("catalog_first", [True, False])
def test_plan_dispute_cannot_reopen_a_zero_window(default_lab, catalog_first):
    lab = default_lab
    routes = _routes(lab, _codex(lab))
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(BASE))
        key = service.route_key("codex")
        shared = parse_codex_quota({"rateLimits": {"planType": "pro", "secondary": None, "primary": {
            "remainingPercent": 0, "windowDurationMins": 300, "resetsAt": BASE + 600}}}, stamp(BASE).isoformat())
        catalog = replace(shared, observed_plan="plus")
        if not catalog_first:
            quota_cache.merge(state, key, shared)
        assert service.catalog_quota(key, lambda: QuotaResult(catalog), float("inf"))
        if catalog_first:
            quota_cache.merge(state, key, shared)
        report = service.read_snapshot("codex")
        assert report["diagnostic"] == "conflict"
        assert _admission(report, BASE) == ("blocked", "quota_exhausted")
        assert _admission(report, BASE + 600) == ("selected", None)
        with state.read() as db:
            evidence = service.projection_history("codex", report, parse_policy(b"schema=1"), db, stamp(BASE))
            assert evidence.diagnostic == "conflict" and not evidence.latest


@pytest.mark.parametrize("veto_first", [True, False])
@pytest.mark.parametrize("field", ["ordinaryUsageAllowed", "spendControlReached", "zero"])
def test_shared_tie_preserves_any_veto_until_newer_observation(default_lab, monkeypatch, field, veto_first):
    from tests.contract.test_quota_signal_replay import CODEX, ROUTE
    from tools.quota_signals.pools import Trace
    from tools.quota_signals.replay import project

    lab = default_lab
    routes = _routes(lab, _codex(lab))
    trace = Trace(CODEX)
    with open_state(lab.root) as state:
        def reader():
            return QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                                utc_clock=lambda: stamp(now))

        writers = []
        for i, veto in enumerate((veto_first, not veto_first, False, False)):
            now = NOW + int(i == 3)
            payload = {"ordinaryUsageAllowed": not (field == "ordinaryUsageAllowed" and veto),
                       "spendControlReached": field == "spendControlReached" and veto,
                       "rateLimits": {"secondary": None, "primary": {
                           "remainingPercent": 0 if field == "zero" and veto else 85,
                           "windowDurationMins": 300, "resetsAt": NOW + 600}}}
            snap = parse_codex_quota(payload, stamp(now).isoformat())
            writer = reader()
            writers.append(writer)
            monkeypatch.setattr(writer, "_probe", lambda *_: QuotaResult(snap))
            assert writer.refresh("codex")
            trace = trace.update(payload, status=0, observed_at=now)
            blocked = (i == 0 and veto_first) or i in (1, 2)
            for service in (*writers, reader()):
                report = service.read_snapshot("codex")
                assert _admission(report, now)[0] == ("blocked" if blocked else "selected")
            assert (project(ROUTE, [trace], now)["advice"] == "native_block") == blocked


@pytest.mark.parametrize("field,veto", [("ordinaryUsageAllowed", False), ("spendControlReached", True)])
def test_fresh_veto_with_expired_meter_matches_replay(default_lab, field, veto):
    from tests.contract.test_quota_signal_replay import CODEX, ROUTE
    from tools.quota_signals.pools import Trace
    from tools.quota_signals.replay import project

    lab = default_lab
    routes = _routes(lab, _codex(lab))
    payload = {field: veto, "rateLimits": {"limitId": "codex", "secondary": None, "primary": {
        "remainingPercent": 85, "windowDurationMins": 300, "resetsAt": NOW - 1}}}
    trace = Trace(CODEX).update(payload, status=0, observed_at=NOW)
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now))
        snap = parse_codex_quota(payload, stamp(NOW).isoformat())
        quota_cache.merge(state, service.route_key("codex"), snap)
        for now, fresh in ((NOW, True), (NOW + 301, False)):
            report = service.read_snapshot("codex")
            assert report["freshness"] == ("fresh" if fresh else "stale")
            assert (project(ROUTE, [trace], now)["advice"] == "native_block") == fresh
            assert _admission(report, now)[0] == ("blocked" if fresh else "selected")


@pytest.mark.parametrize("delta_us,drop", [(600000000, True), (600000001, False), (601000000, False)])
@pytest.mark.parametrize("middle", [True, False])
@pytest.mark.parametrize("fraction", [0, 765432])
def test_microsecond_drop_boundary_matches_head_signal_and_calibration(tmp_path, delta_us, drop, middle, fraction):
    from datetime import timedelta
    from chancery.agents.quota import window_history
    from chancery.usage.capacity import ExclusiveInterval, calibrate
    from tests.unit.test_w3b_capacity import BINDING

    start = METER_NOW - 600
    local = {}
    with open_state(tmp_path / "boundary") as state:
        for offset, left in ((0, 90), (300000000, 80), (delta_us, 70)):
            if not middle and left == 80:
                continue
            at = stamp(start) + timedelta(microseconds=offset + fraction)
            snap = parse_codex_quota({"rateLimits": {"secondary": None, "primary": {
                "remainingPercent": left, "windowDurationMins": 300, "resetsAt": METER_NOW + 900}}}, at.isoformat())
            local = window_history(snap, local)
            quota_cache.merge(state, KEY, snap)
        with state.read() as db:
            view = history.read(db, "codex", quota_cache.cache_key(KEY), history.binding_id(None, KEY), at)
            signal = quota_cache.load(db, KEY).history["default", "primary"]
    _, tasks = _batch([10])
    proof = ExclusiveInterval(BINDING, "meter", "verified", start * history.US, view.latest.us, view.latest.us, True)
    row = calibrate(BINDING, view, tasks, at, proofs=(proof,), issuers=("meter",))
    assert (local["default", "primary"].reason == "abrupt_drop") == drop
    assert (bool(view.latest.breaks), signal.reason == "abrupt_drop", "abrupt_drop" in row["excluded"]) == (drop,) * 3
    assert row["sample_count"] == int(not drop)


def _r4_meter(left, reset, **controls):
    window = {"remainingPercent": left, "windowDurationMins": 300}
    if reset is not None:
        window["resetsAt"] = NOW + reset
    return {"rateLimits": {"primary": window, "secondary": None}, **controls}


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("resets,until", [((None, -1), 300), ((None, 60), 300), ((None, 600), 600),
                                           ((-1, 60), 60), ((-1, -2), 0)])
def test_zero_tie_uses_only_live_deadlines(default_lab, reverse, resets, until):
    _check_tied_deadlines(default_lab, [_r4_meter(0, reset) for reset in resets], reverse, until)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("field,veto", [("ordinaryUsageAllowed", False), ("spendControlReached", True)])
@pytest.mark.parametrize("deny,allow,until", [(600, 60, 600), (60, 600, 300), (None, 600, 300)])
def test_account_tie_keeps_own_deadline(default_lab, reverse, field, veto, deny, allow, until):
    replies = [_r4_meter(85, deny, **{field: veto}), _r4_meter(85, allow, **{field: not veto})]
    _check_tied_deadlines(default_lab, replies, reverse, until)


def _check_tied_deadlines(lab, replies, reverse, until):
    from tests.contract.test_quota_signal_replay import CODEX, ROUTE
    from tools.quota_signals.pools import Trace
    from tools.quota_signals.replay import project

    routes = _routes(lab, _codex(lab))
    trace = Trace(CODEX)
    with open_state(lab.root) as state:
        now = NOW
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now))
        key = service.route_key("codex")
        for payload in reversed(replies) if reverse else replies:
            quota_cache.merge(state, key, parse_codex_quota(payload, stamp(now).isoformat()))
            trace = trace.update(payload, status=0, observed_at=now)
        for offset in (0, 59, 60, 299, 300, 301, 599, 600):
            now = NOW + offset
            report = service.read_snapshot("codex")
            admission = _admission(report, now)[0] == "blocked"
            replay_view = project(ROUTE, [trace], now)
            replay = replay_view["advice"] == "native_block"
            assert (admission, replay) == (offset < until,) * 2, (offset, report)
            assert [w["resets_at"] for w in replay_view["windows"]] == [
                w["resets_at"] for w in report["groups"][0]["windows"]]


@pytest.mark.parametrize("catalog", [True, False])
@pytest.mark.parametrize("complete", [True, False])
@pytest.mark.parametrize("extra", [0, 1])
@pytest.mark.parametrize("compressed", [False, True])
def test_exact_peaks_extend_shared_observations(default_lab, catalog, complete, extra, compressed):
    from datetime import timedelta

    lab = default_lab
    routes = _routes(lab, _codex(lab))
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd, utc_clock=lambda: now)
        key = service.route_key("codex")
        for offset, left in ((0, 90), (60, 85), (300, 80), (600, 70)):
            if offset == 60 and not compressed:
                continue
            now = stamp(NOW + offset) + timedelta(microseconds=765432 + (extra if offset == 600 else 0))
            if offset == 600:
                with state.read() as db:
                    series = quota_cache.load(db, key).history["default", "primary"]
                    assert series.points[0].microsecond == 765432
                    assert series.points[0].remaining == (85 if compressed else 90)
            raw = _r4_meter(left, 1800)
            if not complete:
                del raw["rateLimits"]["secondary"]
            snap = parse_codex_quota(raw, now.isoformat())
            if catalog and offset == 600:
                with state.read() as db:
                    before = rows(db, "qhead"), rows(db, "qhist"), rows(db, "quota")
                assert service.catalog_quota(key, lambda: QuotaResult(snap), float("inf"))
                with state.read() as db:
                    assert before == (rows(db, "qhead"), rows(db, "qhist"), rows(db, "quota"))
            else:
                quota_cache.merge(state, key, snap)
        signal = service.read_snapshot("codex")["groups"][0]["windows"][0]
        expected = "insufficient_samples" if compressed else "estimated"
        assert signal["rate_status"] == (expected if extra else "abrupt_drop")
        assert signal["burn_pp_per_hour"] == (120 if extra and not compressed else None)


@pytest.mark.parametrize("field,veto", [("ordinaryUsageAllowed", False), ("spendControlReached", True)])
def test_successful_empty_release_matches_gate(default_lab, field, veto):
    from tests.contract.test_quota_signal_replay import CODEX, ROUTE
    from tools.quota_signals.pools import Trace
    from tools.quota_signals.replay import project

    lab = default_lab
    routes = _routes(lab, _codex(lab))
    blocked = _r4_meter(85, 600, **{field: veto})
    clear = {"ordinaryUsageAllowed": True, "spendControlReached": False,
             "rateLimits": {"primary": None, "secondary": None}}
    trace = Trace(CODEX).update(blocked, status=0, observed_at=NOW)
    for payload, status in ((clear, 1), ({}, 0), ({"rateLimits": clear["rateLimits"]}, 0)):
        missing = trace.update(payload, status=status, observed_at=NOW + 1)
        assert missing.observed_at == NOW and missing.blocked
    tie = trace.update(clear, status=0, observed_at=NOW)
    assert tie.blocked
    trace = tie.update(clear, status=0, observed_at=NOW + 1)
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(NOW + 1))
        for payload, at in ((blocked, NOW), (clear, NOW + 1)):
            quota_cache.merge(state, service.route_key("codex"), parse_codex_quota(payload, stamp(at).isoformat()))
        assert _admission(service.read_snapshot("codex"), NOW + 1) == ("selected", None)
    assert trace.observed_at == NOW + 1 and not trace.blocked and not trace.series
    assert project(ROUTE, [trace], NOW + 1)["advice"] == "unknown"


@pytest.mark.parametrize("field,veto", [("ordinaryUsageAllowed", False), ("spendControlReached", True)])
@pytest.mark.parametrize("case", ["missing", "empty", "expired", "release", "other_field"])
def test_account_veto_survives_omission(default_lab, field, veto, case):
    from tests.contract.test_quota_signal_replay import CODEX, ROUTE
    from tools.quota_signals.pools import Trace
    from tools.quota_signals.replay import project

    lab = default_lab
    routes = _routes(lab, _codex(lab))
    policy = parse_policy(POLICY)
    first = _r4_meter(85, 600, **{field: veto})
    second = _r4_meter(85, -1 if case == "expired" else 1200)
    if case == "empty":
        second["rateLimits"]["primary"] = None
    elif case == "release":
        second[field] = not veto
    elif case == "other_field":
        second["spendControlReached" if field == "ordinaryUsageAllowed" else "ordinaryUsageAllowed"] = veto
    trace = Trace(CODEX)
    with open_state(lab.root) as state:
        key = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd).route_key("codex")
        for offset, payload in enumerate((first, second)):
            quota_cache.merge(state, key, parse_codex_quota(payload, stamp(NOW + offset).isoformat()), policy=policy)
            trace = trace.update(payload, status=0, observed_at=NOW + offset)
        with state.read() as db:
            assert "veto" not in next(iter(rows(db, "quota").values()))
    # A cold reader sees the original deadline even if all newer windows have expired.
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now))
        for offset in (1, 301, 599, 600, 601):
            now = NOW + offset
            with state.read() as db:
                reports = service.read(policy, {}, ("codex",), db=db)
                advice = quota_projections(db, service, policy, reports, {})["allocation_recommendations"][0]
            blocked = case != "release" and offset < 600
            assert (_admission(reports["codex"], now)[0] == "blocked") == blocked
            assert (project(ROUTE, [trace], now)["advice"] == "native_block") == blocked
            if blocked:
                assert advice["action"] == "avoid"


@pytest.mark.parametrize("control", [{"ordinaryUsageAllowed": False}, {"spendControlReached": True}])
def test_omitted_veto_expires_at_original_fractional_ttl(default_lab, control):
    from tests.contract.test_quota_signal_replay import CODEX, ROUTE
    from tools.quota_signals.pools import Trace
    from tools.quota_signals.replay import project

    lab = default_lab
    routes = _routes(lab, _codex(lab))
    trace = Trace(CODEX)
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: now)
        for offset, payload in enumerate((_r4_meter(85, None, **control), _r4_meter(85, 1200))):
            at = stamp(NOW + offset).replace(microsecond=765432).isoformat()
            quota_cache.merge(state, service.route_key("codex"), parse_codex_quota(payload, at))
            trace = trace.update(payload, status=0, observed_at=at)
        for fraction, blocked in ((765431, True), (765432, False)):
            now = stamp(NOW + 300).replace(microsecond=fraction)
            assert (_admission(service.read_snapshot("codex"), now.timestamp())[0] == "blocked") == blocked
            assert (project(ROUTE, [trace], now.isoformat())["advice"] == "native_block") == blocked


@pytest.mark.parametrize("reverse", [False, True])
def test_equal_time_distinct_control_states_break_rates(default_lab, reverse):
    from tests.contract.test_quota_signal_replay import CODEX, ROUTE
    from tools.quota_signals.pools import Trace
    from tools.quota_signals.replay import project

    lab = default_lab
    routes = _routes(lab, _codex(lab))
    trace = Trace(CODEX)
    replies = [_r4_meter(85, 1800, ordinaryUsageAllowed=False),
               _r4_meter(85, 1800, ordinaryUsageAllowed=True, spendControlReached=True)]
    if reverse:
        replies.reverse()
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now))
        key = service.route_key("codex")
        samples = [(-300, _r4_meter(90, 1800)), (0, replies[0]), (0, replies[1]),
                   (300, _r4_meter(80, 1800, ordinaryUsageAllowed=True, spendControlReached=False))]
        for offset, payload in samples:
            now = NOW + offset
            quota_cache.merge(state, key, parse_codex_quota(payload, stamp(now).isoformat()))
            trace = trace.update(payload, status=0, observed_at=now)
        live = service.read_snapshot("codex")["groups"][0]["windows"][0]
        replay = project(ROUTE, [trace], now)["windows"][0]
        for signal in (live, replay):
            assert (signal["rate_status"], signal["sample_count"], signal["burn_pp_per_hour"]) == (
                "insufficient_samples", 1, None)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("release", ["ordinary", "spend", "neither"])
def test_independent_account_deadlines(default_lab, reverse, release):
    from tests.contract.test_quota_signal_replay import CODEX, ROUTE
    from tools.quota_signals.pools import Trace
    from tools.quota_signals.replay import project

    lab = default_lab
    routes = _routes(lab, _codex(lab))
    trace = Trace(CODEX)
    initial = [_r4_meter(85, 600, ordinaryUsageAllowed=False), _r4_meter(85, 900, spendControlReached=True)]
    controls = {"ordinary": {"ordinaryUsageAllowed": True}, "spend": {"spendControlReached": False}, "neither": {}}
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now))
        key = service.route_key("codex")
        if reverse:
            initial.reverse()
        for offset, payload in ((0, initial[0]), (0, initial[1]), (1, _r4_meter(85, 1500, **controls[release])),
                                (2, _r4_meter(85, 1500))):
            now = NOW + offset
            quota_cache.merge(state, key, parse_codex_quota(payload, stamp(now).isoformat()))
            trace = trace.update(payload, status=0, observed_at=now)
        for age in (2, 599, 600, 899, 900):
            now = NOW + age
            quota = service.read_snapshot("codex")
            ordinary = release != "ordinary" and age < 600
            spend = release != "spend" and age < 900
            assert (quota["ordinary_usage_allowed"] is False, quota["spend_control_reached"] is True) == (ordinary, spend)
            assert (_admission(quota, now)[0] == "blocked") == (ordinary or spend)
            assert (project(ROUTE, [trace], now)["advice"] == "native_block") == (ordinary or spend)


@pytest.mark.parametrize("source", ["catalog", "shared"])
@pytest.mark.parametrize("catalog_first", [True, False])
@pytest.mark.parametrize("shift", [0, 1])
def test_catalog_and_cache_reconcile_omitted_controls(default_lab, source, catalog_first, shift):
    lab = default_lab
    routes = _routes(lab, _codex(lab))
    now = NOW + shift
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now))
        key = service.route_key("codex")
        deny = parse_codex_quota(_r4_meter(85, 600, ordinaryUsageAllowed=False), stamp(NOW).isoformat())
        missing = parse_codex_quota(_r4_meter(85, 1200), stamp(now).isoformat())
        catalog, shared = (deny, missing) if source == "catalog" else (missing, deny)
        if not catalog_first:
            quota_cache.merge(state, key, shared)
        assert service.catalog_quota(key, lambda: QuotaResult(catalog), float("inf"))
        if catalog_first:
            quota_cache.merge(state, key, shared)
        assert _admission(service.read_snapshot("codex"), now)[0] == "blocked"
        for offset, controls in ((2, {"ordinaryUsageAllowed": True}), (3, {})):
            now = NOW + offset
            quota_cache.merge(state, key, parse_codex_quota(_r4_meter(85, 1200, **controls), stamp(now).isoformat()))
            assert _admission(service.read_snapshot("codex"), now)[0] == "selected"


@pytest.mark.parametrize("field,veto", [("ordinaryUsageAllowed", False), ("spendControlReached", True)])
@pytest.mark.parametrize("deny", [True, False])
def test_catalog_watermark_survives_successive_directed_refreshes(default_lab, monkeypatch, field, veto, deny):
    lab = default_lab
    routes = _routes(lab, _codex(lab))
    now = NOW
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now), monotonic_clock=lambda: now)
        key = service.route_key("codex")
        if not deny:
            old = _r4_meter(85, 1800, **{field: veto})
            quota_cache.merge(state, key, parse_codex_quota(old, stamp(NOW - 1).isoformat()))
        catalog = _r4_meter(85, 1200, **{field: veto if deny else not veto})
        reply = QuotaResult(parse_codex_quota(catalog, stamp(now).isoformat()))
        assert service.catalog_quota(key, lambda: reply, float("inf"))
        monkeypatch.setattr(service, "_probe", lambda *_: QuotaResult(
            parse_codex_quota(_r4_meter(85, 2400), stamp(now).isoformat())))
        for age in (0, 301, 602, 903, 1200):
            now = NOW + age
            if age in (301, 602, 903):
                assert service.refresh("codex")
            report = service.read_snapshot("codex")
            assert _admission(report, now)[0] == ("blocked" if deny and age < 1200 else "selected")
            if age == 602:
                # A catalog observation is local. It must not leak into the durable cache.
                cold = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                                    utc_clock=lambda: stamp(now))
                assert _admission(cold.read_snapshot("codex"), now)[0] == ("selected" if deny else "blocked")


@pytest.mark.parametrize("field,veto", [("ordinaryUsageAllowed", False), ("spendControlReached", True)])
def test_expired_shared_watermark_supersedes_catalog(default_lab, field, veto):
    from tests.contract.test_quota_signal_replay import CODEX, ROUTE
    from tools.quota_signals.pools import Trace
    from tools.quota_signals.replay import project

    lab = default_lab
    routes = _routes(lab, _codex(lab))
    now = NOW
    with open_state(lab.root) as state:
        service = QuotaService(routes, RouteBinding(), state=state, env=lab.env, cwd=lab.cwd,
                               utc_clock=lambda: stamp(now))
        key = service.route_key("codex")
        catalog = _r4_meter(85, 1800, **{field: veto})
        snap = parse_codex_quota(catalog, stamp(now).isoformat())
        assert service.catalog_quota(key, lambda: QuotaResult(snap), float("inf"))
        trace = Trace(CODEX).update(catalog, status=0, observed_at=now)
        for age in (1, 599, 600, 601, 902):
            now = NOW + age
            if age in (1, 601, 902):
                payload = _r4_meter(85, 600, **{field: veto}) if age == 1 else _r4_meter(85, 2400)
                quota_cache.merge(state, key, parse_codex_quota(payload, stamp(now).isoformat()))
                trace = trace.update(payload, status=0, observed_at=now)
            assert _admission(service.read_snapshot("codex"), now)[0] == ("blocked" if age < 600 else "selected")
            assert (project(ROUTE, [trace], now)["advice"] == "native_block") == (age < 600)
        with state.read() as db:
            saved = quota_cache.load(db, key)
            assert saved.snapshot.vetoes == trace._vetoes
            control = saved.snapshot.vetoes.ordinary if not veto else saved.snapshot.vetoes.spend
            assert control == ((NOW + 1) * history.US, (NOW + 600) * history.US)
            view = history.read(db, "codex", quota_cache.cache_key(key), history.binding_id(None, key), stamp(now))
            assert view.latest.complete == ("default",)
