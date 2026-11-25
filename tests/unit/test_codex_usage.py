import pytest

from chancery.usage.codex import UsageSnapshot, assess_usage


def counts(inputs, outputs, cached, reasoning):
    return {
        "totalTokens": inputs + outputs,
        "inputTokens": inputs,
        "cachedInputTokens": cached,
        "cacheWriteInputTokens": 0,
        "outputTokens": outputs,
        "reasoningOutputTokens": reasoning,
    }


def sample(turn, total, last=None):
    return UsageSnapshot.from_event({
        "threadId": "native-thread", "turnId": turn,
        "tokenUsage": {"total": counts(*total), "last": counts(*(last or total))},
    })


def test_core_capture_deltas_and_replay_deduplication():
    # Phase-0 core.jsonl lines 56, 108, 146, 178, 203, 233.
    first = sample("first", (20439, 292, 0, 234))
    second = sample("first", (41284, 343, 20352, 234), (20845, 51, 20352, 0))
    following = sample("second", (68346, 390, 40960, 270), (27062, 47, 20608, 36))
    cancelled = sample("cancelled", (95500, 744, 67968, 552), (27154, 354, 27008, 282))
    replay = sample("cancelled", (95500, 744, 67968, 552), (27154, 354, 27008, 282))
    resumed = sample("resumed", (123099, 773, 94976, 570), (27599, 29, 27008, 18))
    samples = (first, second, following, cancelled, resumed)
    receipts = [
        assess_usage(current, previous, new_thread=previous is None)
        for current, previous in zip(samples, (None, *samples))
    ]
    assert all(receipt.state == "counted" and receipt.advance for receipt in receipts)
    assert [receipt.delta for receipt in receipts] == [current.last for current in samples]
    assert {key: receipts[0].delta[key] + receipts[1].delta[key] for key in second.total} == second.total
    assert second.total["totalTokens"] == 41627
    assert receipts[2].delta["totalTokens"] == 27109
    assert assess_usage(replay, cancelled).state == "duplicate"
    assert assess_usage(replay, resumed, already_seen=True).state == "duplicate"


def test_unexplained_cross_turn_growth_anchors_future_samples_without_backfill():
    previous = sample("first", (10, 2, 0, 1))
    current = sample("second", (31, 5, 0, 2), (5, 1, 0, 0))
    first_seen = assess_usage(previous, None)
    assert first_seen.state == "unknown" and first_seen.advance and first_seen.delta is None
    crossed = assess_usage(current, previous)
    assert crossed.reason == "usage_cross_turn_delta_unattributed" and crossed.advance and crossed.delta is None
    assert assess_usage(current, previous, previous_turn_final=True).delta["totalTokens"] == 24
    later = sample("second", (34, 6, 0, 2), (3, 1, 0, 0))
    assert assess_usage(later, current).delta["totalTokens"] == 4
    assert assess_usage(previous, current).reason == "usage_counter_regression"
    assert assess_usage(previous, current, late=True).reason == "late_usage_snapshot"
    assert not assess_usage(previous, current, late=True).advance


def test_bad_or_missing_counters_reject_usage():
    with pytest.raises(ValueError, match="Inconsistent"):
        sample("first", (10, 2, 200, 0))
    with pytest.raises(ValueError, match="Invalid"):
        sample("first", (10, True, 0, 0))
