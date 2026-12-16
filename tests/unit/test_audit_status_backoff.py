"""This bench experiment must never resend a command or reset a deadline."""

import pytest

from tools.bench.audit_backpressure import poll_status


BUSY = {"code": "server_busy", "reason": "audit_backpressure", "lane": "query", "this_call_may_have_sent": False}


class Client:
    def __init__(self, *responses):
        self.now = 0
        self.reads = []
        self.responses = iter(responses)

    def call(self, tool, *, task_id, timeout):
        assert tool == "status" and task_id == "original"
        self.reads.append((self.now, timeout))
        response = next(self.responses)
        if isinstance(response, Exception):
            raise response
        return response

    def pause(self, seconds):
        self.now += round(seconds * 1e9)

    def poll(self, deadline=3_000_000_000):
        return poll_status(self.call, "original", deadline_ns=deadline, clock=lambda: self.now, pause=self.pause)


@pytest.mark.parametrize("other", [
    {"code": "delivery_unknown"}, {"reason": "other"}, {"lane": "control"},
    {"this_call_may_have_sent": True}, {"this_call_may_have_sent": 0}, {"this_call_may_have_sent": None},
])
def test_never_repeat_unknown_delivery_or_an_unrelated_failure(other):
    reply = BUSY | other
    client = Client(reply)
    assert client.poll() is reply
    assert client.reads == [(0, 3)]


@pytest.mark.parametrize("key", list(BUSY))
def test_incomplete_refusal_is_not_permission_to_read_again(key):
    reply = BUSY.copy()
    del reply[key]
    client = Client(reply)
    assert client.poll() is reply
    assert client.reads == [(0, 3)]


def test_only_bound_status_reads_with_decreasing_timeouts_and_no_pacing_after_recovery():
    answer = {"task_id": "original", "state": "running"}
    client = Client(*([BUSY] * 6), answer, BUSY, answer)
    assert client.poll() is answer
    assert client.reads == [(ms * 1_000_000, (3000 - ms) / 1000) for ms in (0, 8, 24, 56, 120, 248, 376)]
    assert client.poll() is answer
    assert client.reads[-2:] == [(376_000_000, 2.624), (384_000_000, 2.616)]


def test_expired_budget_never_sends_and_oversleep_does_not_restart_the_clock():
    client = Client(BUSY)
    with pytest.raises(TimeoutError):
        client.poll(0)
    assert not client.reads
    assert client.poll(8_000_000) is BUSY
    assert client.now == 0 and len(client.reads) == 1
    late = Client(BUSY)
    assert poll_status(late.call, "original", deadline_ns=10_000_000, clock=lambda: late.now,
                       pause=lambda seconds: late.pause(seconds + 0.005)) is BUSY
    assert len(late.reads) == 1


def test_limit_attempts_and_do_not_retry_wire_failure():
    client = Client(*([BUSY] * 17))
    assert client.poll(60_000_000_000) is BUSY
    assert len(client.reads) == 17 and client.now == 1_656_000_000
    lost = Client(BUSY, EOFError())
    with pytest.raises(EOFError):
        lost.poll()
    assert len(lost.reads) == 2


def test_bad_deadline_or_malformed_reply_cannot_initiate_more_reads():
    client = Client(None)
    with pytest.raises(ValueError, match="monotonic deadline"):
        client.poll(float("nan"))
    assert not client.reads
    assert client.poll() is None and client.reads == [(0, 3)]


@pytest.mark.parametrize("attempt", [-1, True, 1.0, 16, 10**12])
def test_invalid_or_spent_attempt_counter_cannot_index_a_new_wait(attempt):
    from tools.bench.audit_backpressure import status_delay_ns

    assert status_delay_ns(BUSY, attempt, 1_000_000_000) is None
