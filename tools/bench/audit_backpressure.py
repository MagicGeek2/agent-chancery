"""Offline pacing experiment for one already-running status poll. No server changes."""

import time


# Sixteen delayed polls at most, even with a very long outer deadline.
_DELAYS_MS = (8, 16, 32, 64) + (128,) * 12


def status_delay_ns(reply, attempt, remaining_ns):
    """Return a bounded wait for a confirmed query refusal, or no retry."""
    if (not isinstance(reply, dict) or reply.get("code") != "server_busy"
            or reply.get("reason") != "audit_backpressure" or reply.get("lane") != "query"
            or reply.get("this_call_may_have_sent") is not False
            or type(attempt) is not int or not 0 <= attempt < len(_DELAYS_MS)
            or type(remaining_ns) is not int):
        return None
    delay = _DELAYS_MS[attempt] * 1_000_000
    return delay if delay < remaining_ns else None


def poll_status(call, task_id, *, deadline_ns, clock=time.monotonic_ns, pause=time.sleep):
    """Read the same task until a non-pressure reply, the retry bound or the original deadline.

    The caller supplies a decoded MCP client, never a generic action to replay.
    Preserve the last refusal when the remaining budget cannot fit another wait.
    Transport errors, including lost replies, propagate without another RPC.
    """
    if type(deadline_ns) is not int:
        raise ValueError("expected monotonic deadline in nanoseconds")
    reply = None
    for attempt in range(len(_DELAYS_MS) + 1):
        remaining = deadline_ns - clock()
        if remaining <= 0:
            if reply is None:
                raise TimeoutError("status deadline reached")
            return reply
        reply = call("status", task_id=task_id, timeout=remaining / 1e9)
        delay = status_delay_ns(reply, attempt, deadline_ns - clock())
        if delay is None:
            return reply
        pause(delay / 1e9)
