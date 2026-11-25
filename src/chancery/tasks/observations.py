"""Share the Codex history-reader process budget across all tasks in one MCP."""

from collections.abc import Callable
from dataclasses import dataclass
import heapq
from itertools import count
from math import inf
from threading import Condition, Thread

from chancery.native.process import ProcessExit


@dataclass
class _RetiringObservation:
    inspect: Callable[[bool], tuple[ProcessExit, list[dict]]]
    diagnose: Callable[[ProcessExit, list[dict], float | None], None]
    state: ProcessExit
    release_after: float
    check_after: float
    reported_processes: list[dict] | None = None


class CodexObservationBudget:
    # Real cross-process handshakes in the phase-0 captures took 0.38–0.52 s.
    # Two slots overlap that latency while spacing out the expensive launches.
    LIMIT = 2
    START_INTERVAL = 0.25
    REAP_INTERVAL = 0.1
    # Give an unverified exit another full transport-shutdown window.
    EXIT_QUARANTINE = 3.0
    LIVE_RECHECK = 1.0

    def __init__(self, clock):
        self._clock = clock
        self._condition = Condition()
        self._queue = []
        self._order = count()
        self._active = {}
        self._launching = None
        self._next_start = 0.0
        self._stopping = False
        self._worker = Thread(target=self._run, name="chancery-codex-observations", daemon=True)
        self._worker.start()

    def _available(self):
        return self._launching is None and len(self._active) < self.LIMIT

    def _reserve(self):
        slot = object()
        self._active[slot] = None
        self._launching = slot
        return slot

    def reserve(self, after):
        """Let an executor start immediately if no ready task is already queued."""
        with self._condition:
            now = self._clock()
            if (not self._stopping and self._available() and now >= max(after, self._next_start)
                    and (not self._queue or self._queue[0][0] > now)):
                return self._reserve()
            return None

    def submit(self, after, grant):
        with self._condition:
            if not self._stopping:
                ready = max(self._clock(), after)
                heapq.heappush(self._queue, (ready, next(self._order), grant))
                self._condition.notify()

    def waiting_for_slot(self):
        with self._condition:
            # An unknown exit has a bounded release time. A known live
            # process may keep its slot, so a retrying reader can still yield.
            return (len(self._active) >= self.LIMIT and self._launching is None
                    and all(retiring is None or retiring.state is ProcessExit.ALIVE
                            for retiring in self._active.values()) and bool(self._queue)
                    and max(self._next_start, self._queue[0][0]) <= self._clock())

    def started(self, slot):
        # Count from the actual spawn, even if preparing the connection took time.
        with self._condition:
            if self._launching is slot:
                self._launching = None
                self._next_start = self._clock() + self.START_INTERVAL
                self._condition.notify()

    def release(self, slot, *, inspect=None, diagnose=None):
        retiring = None
        if inspect is not None:
            state, _ = inspect(True)
            if state is not ProcessExit.EXITED:
                now = self._clock()
                deadline = now + self.EXIT_QUARANTINE if state is ProcessExit.UNKNOWN else inf
                retiring = _RetiringObservation(inspect, diagnose, state, deadline, now)
        with self._condition:
            if slot not in self._active:
                return
            if retiring is not None:
                self._active[slot] = retiring
            else:
                del self._active[slot]
            if self._launching is slot:
                self._launching = None
            self._condition.notify()

    def stop(self):
        with self._condition:
            self._stopping = True
            self._queue.clear()
            self._condition.notify()

    def join(self, timeout):
        self._worker.join(timeout)

    def _reap(self, slot, observation):
        now = self._clock()
        state, processes = observation.inspect(observation.state is ProcessExit.ALIVE or now >= observation.release_after)
        if state is ProcessExit.EXITED:
            self.release(slot)
            return
        if state is not observation.state:
            with self._condition:
                observation.state = state
            observation.release_after = now + self.EXIT_QUARANTINE if state is ProcessExit.UNKNOWN else inf
        if state is ProcessExit.ALIVE:
            if processes != observation.reported_processes:
                observation.diagnose(state, processes, None)
                observation.reported_processes = processes
            observation.check_after = self._clock() + self.LIVE_RECHECK
        elif now >= observation.release_after:
            observation.diagnose(state, processes, self.EXIT_QUARANTINE)
            self.release(slot)
        else:
            observation.check_after = self._clock() + self.REAP_INTERVAL

    def _run(self):
        while True:
            retiring = None
            with self._condition:
                while not self._stopping:
                    now = self._clock()
                    checks = [(min(status.release_after, status.check_after), slot, status)
                              for slot, status in self._active.items() if status is not None]
                    delay = None
                    if checks:
                        due, retire_slot, status = min(checks, key=lambda check: check[0])
                        delay = due - now
                        if delay <= 0:
                            retiring = retire_slot, status
                            break
                    if self._available() and self._queue:
                        due = max(self._next_start, self._queue[0][0])
                        remaining = due - now
                        if remaining <= 0:
                            _, _, grant = heapq.heappop(self._queue)
                            slot = self._reserve()
                            break
                        delay = remaining if delay is None else min(delay, remaining)
                    self._condition.wait(delay)
                else:
                    return
            if retiring is not None:
                self._reap(*retiring)
            else:
                grant(slot)
