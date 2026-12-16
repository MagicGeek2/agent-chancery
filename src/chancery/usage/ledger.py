"""Import selected usage originals under a source lease."""

from collections import Counter
from dataclasses import dataclass
import time

from chancery.state.modeb_usage import ModeBUsage, usage_stream

from .source import PROVIDERS, Problem


_CLAIM_SECONDS = 45


@dataclass(frozen=True)
class Scope:
    project: str | None
    run: str | None
    phase: str | None
    binding: dict
    roles: dict
    state: str = "complete"
    reasons: tuple[str, ...] = ()


class Importer:
    def __init__(self, state):
        self.state, self.outcomes, self.problems = state, {}, []
        self.ledger = ModeBUsage(state)

    def capture(self, kind, scope, load, *, caller_selection=None):
        stream = usage_stream(PROVIDERS[kind], kind, scope)
        deadline = time.monotonic() + _CLAIM_SECONDS
        while (lease := self.state.leases.try_acquire("host", f"usage:{stream}")) is None:
            if time.monotonic() >= deadline:
                raise RuntimeError("usage source is still claimed by another reader")
            time.sleep(0.025)
        with lease:
            result, batch, scopes = self._load(kind, scope, load, caller_selection)
            if batch.kind != kind or batch.scope != scope:
                raise ValueError("settlement source does not match its claim")
            committed = self.ledger.apply_batch(batch, scopes=scopes)
        self._notice(kind, scope, batch, scopes, committed)
        return result

    @staticmethod
    def _load(kind, scope, load, caller_selection):
        if caller_selection is None:
            return load()
        batch = load()
        binding = {"provider": PROVIDERS[kind], "caller_session_id": scope[0],
                   **batch.original(), **caller_selection}
        reasons = tuple(problem.reason for problem in batch.problems)
        window = Scope(project=batch.project, run=None, phase=None, binding=binding,
                       roles={unit.key: "selected" for unit in batch.units},
                       state="unknown_unsettled" if reasons else "complete", reasons=reasons)
        return batch, batch, [window]

    def _notice(self, kind, scope, batch, scopes, committed):
        for key, status in committed.items():
            identity = kind, scope, key
            if self.outcomes.get(identity) in {None, "duplicate"} or status == "conflict":
                self.outcomes[identity] = status
        self.problems.extend(p.describe(batch.source) for p in batch.problems)
        reported = {p.reason for p in batch.problems}
        self.problems.extend(Problem(reason).describe(batch.source) for window in scopes
                             for reason in window.reasons if reason not in reported)

    def missing_callers(self, kind, selection, problems):
        for problem in problems:
            if problem not in self.problems:
                binding = {"provider": PROVIDERS[kind], "source": problem["source"], **selection}
                self.missing(Scope(project=None, run=None, phase=None, binding=binding, roles={},
                                   state=problem["state"], reasons=(problem["reason"],)), problem=problem)

    def missing(self, scope, *, problem=None):
        self.ledger.put_scope("unavailable", "import", scope)
        if problem:
            self.problems.append(problem)
        else:
            status = "failed" if scope.state == "failed" else "unknown"
            self.problems.extend(Problem(reason, state=status).describe(scope.binding.get("source")) for reason in scope.reasons)

    def receipt(self):
        unique = {(p["state"], p.get("source"), p.get("line"), p["reason"]): p for p in self.problems}
        counts = dict.fromkeys(("inserted", "duplicate", "enriched", "conflict", "failed", "unknown"), 0)
        counts.update(Counter((*self.outcomes.values(), *(key[0] for key in unique))))
        return counts, list(unique.values())
