"""Production quota precision, window types and exact inventory bindings."""

import pytest

from chancery.agents.quota import agy_quota_group, parse_agy_quota, parse_codex_quota, parse_kimi_quota
from tests.unit.test_quota import STAMP, agy_bucket, agy_group, agy_payload, codex_windows, kimi_windows


@pytest.mark.parametrize("ratio,used,left", [
    (0.57, 57, 43), (0.123456789, 12.345679, 87.654321), (0.000000015, 0.000002, 99.999998),
    (0.999999995, 100, 0), (0, 0, 100), (1, 100, 0),
])
def test_normalize_before_recording(ratio, used, left):
    kimi = parse_kimi_quota(200, kimi_windows(ratio=ratio), STAMP)
    agy = parse_agy_quota(0, agy_payload(agy_group("Gemini Models", agy_bucket("gemini-5h", "5h", ratio))), STAMP)
    assert kimi.groups[0].windows[0].remaining_percent == left
    assert agy.groups[0].windows[0].remaining_percent == used
    codex = parse_codex_quota(codex_windows({"usedPercent": used}, {"remainingPercent": left}), STAMP)
    assert [w.remaining_percent for w in codex.groups[0].windows] == [left, left]


def test_codex_rounds_direct_and_derived_balances_at_six_places():
    data = codex_windows({"usedPercent": 0.123456789}, {"remainingPercent": 42.0000005})
    assert [w.remaining_percent for w in parse_codex_quota(data, STAMP).groups[0].windows] == [99.876543, 42]


def test_kimi_independent_months_and_rolling_reset():
    payload = kimi_windows(ratio=0.57)
    usages = payload["data"]["quota"]["usages"]
    usages.update(monthTotal=usages["limit5h"], monthCode={"usedRatio": 0.97})
    group, = parse_kimi_quota(200, payload, STAMP).groups
    assert group.complete
    assert [(w.slot, w.duration_minutes, w.remaining_percent, w.reset_state) for w in group.windows] == [
        ("5h", 300, 43, "rolling"), ("7d", 10080, 80, "unknown"),
        ("month_total", None, 43, "scheduled"), ("month_code", None, 3, "unknown"),
    ]
    assert group.windows[0].expired(1798761600) and not group.windows[0].expired(1798761599)
    del usages["limit7d"]
    assert parse_kimi_quota(200, payload, STAMP).complete
    usages["monthCode"] = {"usedRatio": True}
    assert not parse_kimi_quota(200, payload, STAMP).complete
    usages.clear()
    usages.update(monthCode={"usedRatio": 0.3})
    only = parse_kimi_quota(200, payload, STAMP)
    assert not only.complete and only.groups[0].windows[0].remaining_percent == 70


def test_quota_binding_covers_only_confirmed_combinations():
    for family in ("claude-opus-5-5", "claude-sonnet-5-5"):
        assert agy_quota_group(family) == "claude_gpt"
        for effort in ("low", "medium", "high"):
            assert agy_quota_group(f"{family}-{effort}") == "claude_gpt"
    assert agy_quota_group("gemini-4-hydrogen-xhigh") == "gemini"
    for item in (None, [], "claude-sonnet-5-5-xhigh", "gemini-4-carbon-xhigh", "claude-opus-5-5-high-ish",
                 "gemini-pro-orchestrator", "gpt-unknown", "Claude", "other"):
        assert agy_quota_group(item) is None
