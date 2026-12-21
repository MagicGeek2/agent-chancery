"""Only fresh, unambiguous, native evidence may reassure or interrupt a lead."""

from datetime import UTC, datetime, timedelta
import json

import pytest

from chancery.agents.quota import NATIVE_SOURCES
from chancery.agents.quota_alerts import lead, project
from chancery.api.identity import CallerIdentity
from chancery.hosts import modeb_codex, render
from chancery.policy.config import InvalidPolicy, QuotaAlert, parse_policy


NOW = datetime(2026, 12, 20, tzinfo=UTC)
ALERT = {"level": "pause", "action": "save_checkpoint_and_pause", "window": "7d", "left": 3}


def config(fields):
    return parse_policy(("schema=1\n[notifications.quota_alert]\n" + fields).encode()).quota_alert


def test_legacy_and_fractional_thresholds():
    assert parse_policy(b"schema=1").quota_alert == QuotaAlert(True, 10, 5, ("5h", "7d"))
    assert config('windows=["7d"]\nenabled=false\npause_remaining_percent=0\nwarn_remaining_percent=2.5') == (
        QuotaAlert(False, 2.5, 0, ("7d",)))


@pytest.mark.parametrize("fields", [
    "enabled=1", "warn_remaining_percent=true", "pause_remaining_percent=false", "warn_remaining_percent=nan",
    "pause_remaining_percent=-inf", "warn_remaining_percent=inf", "warn_remaining_percent=101",
    "pause_remaining_percent=-1", "pause_remaining_percent=10", "pause_remaining_percent=11",
    'warn_remaining_percent="10"', 'windows="5h"', 'windows=["1d"]', 'windows=["5h","5h"]', "windows=[]",
])
def test_invalid_notification_policy(fields):
    with pytest.raises(InvalidPolicy, match="quota_alert"):
        config(fields)


def report(short, long):
    windows = [{"slot": slot, "duration_minutes": minutes, "remaining_percent": value}
               for slot, minutes, value in (("primary", 10080, long), ("secondary", 300, short)) if value is not None]
    return {"basis": "native_live", "source": NATIVE_SOURCES["codex"], "observed_at": NOW.isoformat(),
            "freshness": "fresh", "groups": [{"group": "default", "windows": windows}]}


@pytest.mark.parametrize("short,long,level,window", [
    (None, 11, "unknown", None), (11, None, "unknown", None), (None, 10, "warn", "7d"),
    (5, None, "pause", "5h"), (10, 5, "pause", "7d"), (9, 15, "warn", "5h"), (11, 14, "ok", "5h"),
])
def test_codex_duration_not_slot_and_partial_evidence(short, long, level, window):
    data = report(short, long)
    alert = project("codex", "default", data, QuotaAlert(), NOW)
    assert (alert["level"], alert.get("window")) == (level, window)
    assert alert["action"] == {"unknown": "refresh_quota", "ok": "none", "warn": "prepare_checkpoint",
                               "pause": "save_checkpoint_and_pause"}[level]
    assert project("codex", "default", data, QuotaAlert(enabled=False), NOW)["action"] == "none"


def test_ttl_reset_and_diagnostics():
    data = report(1, 13)
    for age, level in ((-0.001, "unknown"), (300, "pause"), (300.001, "unknown")):
        assert project("codex", "default", data, QuotaAlert(), NOW + timedelta(seconds=age))["level"] == level
    for change in ({"basis": "configured_budget"}, {"diagnostic": "conflict"}, {"diagnostic": "clock_reversed"}):
        assert project("codex", "default", data | change, QuotaAlert(), NOW)["coverage"] == "unobserved"
    data["groups"][0]["windows"][1]["resets_at"] = int(NOW.timestamp())
    assert project("codex", "default", data, QuotaAlert(), NOW)["level"] == "unknown"
    assert project("codex", "default", data, QuotaAlert(windows=("7d",)), NOW)["level"] == "ok"


@pytest.mark.parametrize("family", ["grok", "dsh", "claude"])
def test_local_budget_is_never_native(family):
    alert = lead(None, parse_policy(b"schema=1"), None, CallerIdentity(family, "startup_label"))
    assert alert["reason"] == "native_quota_unavailable"
    assert alert["coverage"] == "unobserved"


def test_alert_never_displaces_task_content(monkeypatch):
    item = {"task_id": "task", "turn_id": "turn", "operation_id": "op", "event": "needs_interaction",
            "request_id": "question", "generation": 9, "prompt_terminal": False, "final": False}
    small = json.loads(render.notification_frame(item, ceiling=1024, quota_alert=ALERT))
    assert small["quota_alert"] == ALERT
    for length in range(100, 850, 10):
        request = {**item, "request_id": "x" * length}
        raw = render.notification_frame(request, ceiling=1024)
        if len(raw) > 950 and "request_id" in json.loads(raw):
            break
    assert len(raw) <= 1024 and json.loads(raw)["request_id"] == request["request_id"]
    assert render.notification_frame(request, ceiling=1024, quota_alert=ALERT) == raw
    group = "a" * 32
    plain, indices = modeb_codex._prompt_context(group, [item])
    rich, shown = modeb_codex._prompt_context(group, [item], ALERT)
    context = json.loads(json.loads(rich)["hookSpecificOutput"]["additionalContext"])
    assert context["quota_alert"] == ALERT and context["notification_id"] == group
    assert shown == indices and context["events"][0]["request_id"] == "question"
    monkeypatch.setattr(modeb_codex, "CODEX_CEILING_BYTES", len(plain))
    assert modeb_codex._prompt_context(group, [item], ALERT) == (plain, indices)


def test_r1_kimi_permission_priority_at_1024_bytes():
    from types import SimpleNamespace
    from chancery.hosts.modeb_watch import _watch_frame

    claim = SimpleNamespace(delivery=SimpleNamespace(notification_id="a" * 32))
    sub = {"host": "kimi"}
    item = {"task_id": "task", "turn_id": "turn", "operation_id": "op", "event": "needs_interaction",
            "kind": "permission", "request_id": "request", "generation": 2, "prompt_terminal": False, "final": False}
    assert json.loads(_watch_frame(item, claim, sub, ALERT))["quota_alert"] == ALERT
    for length in range(1, 400):
        item["request_id"] = "q" * length
        base = _watch_frame(item, claim, sub)
        if 941 <= len(base) <= 960:
            break
    assert 941 <= len(base) <= 960
    assert _watch_frame(item, claim, sub, ALERT) == base
    body = json.loads(base)
    assert body["request_id"] == item["request_id"] and body["generation"] == 2
    assert body["kind"] == "permission" and "read" in body and "ref" in body


def test_r2_removed_window_waits_for_confirmed_recovery():
    from chancery.agents.quota_alerts import advance
    from chancery.agents.quota_history import Sample
    from chancery.agents.quota_signals import Point

    at = int(NOW.timestamp())
    old = Point("default", "primary", at, 7, None, 300)
    replacement = Point("default", "secondary", at + 2, 95, None, 10080)
    policy = QuotaAlert(windows=("7d",))

    def observe(offset, points, rules, previous):
        sample = Sample((at + offset) * 1000000, 1, 1, (), points)
        return advance("codex", rules, "pool", sample, previous)

    prior = observe(0, (old,), QuotaAlert(), {})
    pending = observe(1, (), policy, prior)
    events = []
    assert project("codex", "default", report(None, None), policy, NOW,
                   transitions=pending, events=events)["level"] == "unknown"
    assert not events
    recovered = observe(2, (replacement,), policy, pending)
    assert set(recovered) == {"default/7d"}
    assert recovered["default/7d"]["level"] == "ok"
    assert recovered["default/7d"]["event_id"] != prior["default/5h"]["event_id"]
