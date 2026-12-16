"""Verify the same arithmetic at the production snapshot boundary and on the compact list."""

from dataclasses import replace
from datetime import UTC, datetime

import pytest

from chancery.agents.quota import Group, QuotaResult, QuotaSnapshot, Window, public_groups, quota_summary, window_history
from chancery.agents.quota_signals import HORIZON, LIMIT
from tests.unit.test_quota import NOW, quota_service


def observation(at, left, *, reset=NOW + 9000, duration=300, kind="scheduled"):
    window = Window("primary", duration, left, reset, kind)
    return QuotaSnapshot("codex_rate_limits_read", datetime.fromtimestamp(at, UTC).isoformat(),
                         (Group("default", (window,), True),))


@pytest.mark.parametrize("left,pace", [(56, "behind"), (55, "on_pace"), (45, "on_pace"), (44, "ahead"), (0, "critical")])
def test_one_observation_needs_no_rate(left, pace):
    group, = public_groups(observation(NOW, left), NOW)
    row, = group["windows"]
    assert row["elapsed_percent"] == 50 and row["pace_ratio"] == (100-left) / 50
    assert row["seconds_until_reset"] == 9000 and row["rate_status"] == "insufficient_samples"
    assert row["sample_count"] == 1 and row["sample_span_seconds"] == 0
    assert row["burn_pp_per_hour"] is row["estimated_exhaustion_at"] is row["will_exhaust_before_reset"] is None
    assert row["pace_state"] == group["advice"] == pace


@pytest.mark.parametrize("kind,duration,reset,reason", [
    ("not_started", 300, None, "not_started"), ("rolling", 300, NOW + 9000, "rolling"),
    ("scheduled", None, NOW + 100, "no_duration"), ("scheduled", 300, NOW, "expired"),
    ("scheduled", 300, NOW + 18001, "before_start"), ("unknown", None, None, "unknown"),
])
def test_unavailable_pace_is_not_a_fixed_window(kind, duration, reset, reason):
    for left in (70, 0):
        snap = observation(NOW, left, kind=kind, duration=duration, reset=reset)
        group, = public_groups(snap, NOW)
        row, = group["windows"]
        assert row["rate_status"] == reason
        assert row["pace_state"] == ("critical" if left == 0 and reason not in ("expired", "before_start") else "unknown")
        assert row["pace_ratio"] is row["elapsed_percent"] is row["estimated_exhaustion_at"] is None


def test_production_rate_and_grouped_advice(quota_service, monkeypatch):
    service, clock = quota_service
    values = iter([40, 32, 25])
    monkeypatch.setattr(service, "_probe", lambda *_: QuotaResult(observation(clock["utc"], next(values))))
    for index in range(3):
        clock.update(utc=NOW + 300 * index, monotonic=300 * index)
        service.refresh("codex")
    live = service.read_snapshot("codex")
    assert live["quota_scope"] == "process_local" and live["age_seconds"] == 0
    report = quota_summary(live)
    assert report["advice"] == live["advice"] == "critical"
    row, = report["groups"][0]["windows"]
    assert row["rate_status"] == "estimated" and row["sample_count"] == 3 and row["sample_span_seconds"] == 600
    assert row["burn_pp_per_hour"] == 90 and row["estimated_exhaustion_at"] == NOW + 1600
    assert row["will_exhaust_before_reset"] is True
    assert quota_summary(live, grouped=True, group=None)["advice"] == "unknown"
    clock.update(utc=NOW + 900, monotonic=900)
    stale = service.read_snapshot("codex")
    assert stale["freshness"] == "stale" and stale["age_seconds"] == 300
    assert stale["advice"] == "unknown"
    assert stale["groups"][0]["windows"][0]["burn_pp_per_hour"] is None


@pytest.mark.parametrize("offset,left,reason", [
    (600, 50.1, "abrupt_drop"), (600, 61, "replenished"), (2101, 59, "gap"),
    (200, 59, "clock_reversed"), (300, 59, "conflict"),
])
def test_production_series_segments_and_fails_closed(offset, left, reason):
    history = {}
    for t, amount in [(0, 70.1), (300, 60.0), (offset, left)]:
        snap = observation(NOW + t, amount)
        history = window_history(snap, history)
    report, = public_groups(snap, NOW + offset, history=history)
    row, = report["windows"]
    assert row["rate_status"] == reason and row["sample_count"] == 1
    assert row["burn_pp_per_hour"] is row["estimated_exhaustion_at"] is None
    if reason != "gap":
        assert report["advice"] == "unknown"
    changed = observation(NOW + 2401, 52, reset=NOW + 9200)
    updated = window_history(changed, history)
    assert updated["default", "primary"].reason == "window_changed"
    assert window_history(replace(snap, groups=(Group("default", (), False),)), updated) == {}


def test_production_history_is_bounded_by_buckets_and_age():
    history = {}
    for age in range(-2 * HORIZON, 1, 100):
        snap = observation(NOW + age, 60, duration=10080)
        history = window_history(snap, history)
        assert len(history["default", "primary"].points) <= LIMIT
    series = history["default", "primary"]
    assert len(series.points) == LIMIT == 73
    assert 21000 <= series.points[-1].at - series.points[0].at <= HORIZON
    assert series.project(NOW)["burn_pp_per_hour"] == 0
