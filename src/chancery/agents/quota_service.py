"""Read and refresh authorized quota observations for a native route."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime
import os
from pathlib import Path
from subprocess import TimeoutExpired
from threading import BoundedSemaphore, Condition, Lock
from time import monotonic, sleep, time_ns
from uuid import uuid4

from chancery.providers import NATIVE_QUOTA_PROVIDERS
from chancery.common import ToolError
from chancery.native.env import clean_child_env
from chancery.policy.config import INITIAL_POLICY, parse_policy
from chancery.policy.overrides import admission_view
from chancery.policy.selection import RouteBinding, check_provider_route
from chancery.state.modeb_store import AuditCall, ModeBState

from . import quota_cache
from .probe import AGY_QUOTA_SECONDS, KIMI_QUOTA_SECONDS, probe_agy_quota, probe_kimi_quota
from .quota import (
    NATIVE_SOURCES, QuotaResult, QuotaSnapshot, advice, codex_quota_hint, configured_quota, public_groups,
    quota_read, window_history,
)
from .quota_signals import QUOTA_TTL_SECONDS, Series
from .routes import path_failure, program_file_identity, resolve_program


QUOTA_RETRY_SECONDS = 30
REFRESH_SECONDS = 10
_POLICY_RETRY_SECONDS = .1
_PROBE_LIMIT = 2
_PROBE_SLOTS = BoundedSemaphore(_PROBE_LIMIT)
_CONTEXT_FIELDS = ("HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "PATH")


@dataclass(frozen=True)
class _RouteKey:
    provider: str
    binding: RouteBinding
    entry_id: str
    cwd: str
    context: tuple
    program: tuple[str | None, str | None]


@dataclass(frozen=True)
class _Attempt:
    at: str
    finished: float
    outcome: str
    reason: str | None
    expired_resets: frozenset[int]

    def public(self):
        return {"at": self.at, "outcome": self.outcome, "reason": self.reason}


@dataclass(frozen=True)
class _Entry:
    snapshot: QuotaSnapshot | None = None
    observed: float = 0.0
    catalog: _Attempt | None = None
    directed: _Attempt | None = None
    history: dict[tuple[str, str], Series] | None = None
    shared: bool = False

    @property
    def last_attempt(self):
        return max((item for item in (self.directed, self.catalog) if item is not None),
                   key=lambda item: item.finished, default=None)


class QuotaService:
    def __init__(self, routes, binding, *, state=None, env=None, cwd=None, monotonic_clock=monotonic,
                 utc_clock=lambda: datetime.now(UTC), codex_binary=None, read_policy=None, cache_target=None):
        self.routes = routes
        self.binding = binding
        self.state = state
        self._read_policy = read_policy
        self._cache_target = cache_target
        self.env = clean_child_env(env)
        self._cwd = cwd if callable(cwd) else lambda _provider: cwd
        self._codex_binary = codex_binary
        self._clock = monotonic_clock
        self.utc_clock = utc_clock
        self._condition = Condition()
        self._publication = Lock()
        self._entries = {}
        self._inflight = set()
        self._closing = False

    def route_key(self, provider):
        route = self.routes.get(provider)
        if route is None:
            return None
        cwd = str(Path(self._cwd(provider) or Path.cwd()).absolute())
        path = self.codex_executable(route, cwd) if provider == "codex" else route.path
        context = tuple((field, self.env.get(field)) for field in _CONTEXT_FIELDS)
        return _RouteKey(provider, self.binding, route.entry_id, cwd, context,
                         (path, program_file_identity(path) if path is not None else None))

    def codex_executable(self, route, workspace):
        binary = self._codex_binary or route.path or "codex"
        return resolve_program(os.path.expanduser(binary), env=self.env, cwd=workspace)

    def check_route(self, policy, provider):
        if provider not in self.routes or provider not in policy.permissions:
            raise ToolError("provider_unavailable", "This registration has no route for the provider.",
                            provider=provider, reason="route_not_configured")
        check_provider_route(policy, provider, self.binding)

    def allowed(self, policy, provider):
        try:
            self.check_route(policy, provider)
        except ToolError:
            return False
        return True

    @contextmanager
    def _authorized(self, provider, *, persist=False):
        # An immutable CLI inspection closes its own file descriptors. Never
        # overlap that close with this process's SQLite writer on the same inode.
        with self._publication, self._policy_scope(provider, persist) as state:
            yield state

    @contextmanager
    def _policy_scope(self, provider, persist):
        if self.state is None:
            self.check_route(self._read_policy() if self._read_policy else parse_policy(INITIAL_POLICY), provider)
            if not persist or self._cache_target is None:
                yield None
                return
        from chancery.policy.store import POLICY_LEASE, policy_read

        with ExitStack() as stack:
            state = self.state
            if state is None:
                # The CLI only opens a writer after a successful directed probe.
                root, generation = self._cache_target
                state = stack.enter_context(ModeBState.open(root))
                if state.generation != generation:
                    raise ToolError("quota_unobserved", "State generation changed.", reason="route_mismatch")
            deadline = monotonic() + _POLICY_RETRY_SECONDS
            while (lease := state.leases.try_acquire("policy", POLICY_LEASE)) is None:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise ToolError("policy_unavailable", "The active policy is busy.", reason="policy_busy")
                sleep(min(.01, remaining))
            with lease:
                with policy_read(state) as (snapshot, db):
                    self.check_route(admission_view(snapshot, db).document, provider)
                yield state

    def stop(self):
        with self._condition:
            self._closing = True
            self._condition.notify_all()

    @staticmethod
    def _due(entry, *, catalog, now, utc_now):
        last = entry.catalog if catalog else entry.directed
        snapshot = entry.snapshot
        resets = snapshot.expired_resets(utc_now) if snapshot is not None else frozenset()
        if last is not None:
            interval = QUOTA_TTL_SECONDS if last.reason == "method_unsupported" else QUOTA_RETRY_SECONDS
            if now - last.finished < interval and resets <= last.expired_resets:
                return False
        if snapshot is None or resets or now - entry.observed >= QUOTA_TTL_SECONDS:
            return True
        return not snapshot.complete and now - entry.observed >= QUOTA_RETRY_SECONDS

    def _take(self, key, *, catalog, deadline):
        with self._condition:
            while key in self._inflight and not catalog and not self._closing:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(remaining)
            if self._closing or key in self._inflight or monotonic() >= deadline:
                return False
            if self.route_key(key.provider) != key:
                return False
            entry = self._entries.get(key, _Entry())
            if not self._due(entry, catalog=catalog, now=self._clock(), utc_now=self.utc_clock().timestamp()):
                return False
            if catalog and not _PROBE_SLOTS.acquire(blocking=False):
                return False
            self._inflight.add(key)
            return True

    def _complete(self, key, *, catalog, result, started_utc, started, on_probe):
        provider = key.provider
        try:
            directed = not catalog and result.snapshot is not None
            with self._authorized(provider, persist=directed) as state:
                publish = self.route_key(provider) == key and result.program in (None, key.program)
                if publish:
                    with self._condition:
                        publish = not self._closing
                        if publish:
                            shared = (quota_cache.merge(state, key, result.snapshot, clock=self.utc_clock)
                                      if directed and state else None)
                            self._publish(key, catalog, result, started_utc, shared)
        except ToolError:
            publish = False
        self._observe_probe(provider, result, on_probe, publish, started)
        return result if publish else None

    def _observe_probe(self, provider, result, on_probe, publish, started):
        if not result.probed:
            return
        outcome, reason = (result.outcome, result.reason) if publish else ("failed", "route_mismatch")
        elapsed_ms = round((monotonic() - started) * 1000, 3)
        if on_probe is not None:
            on_probe(provider, outcome, reason, elapsed_ms)
        elif self.state is not None:
            invocation = uuid4().hex
            with self.state.write(notify=False) as tx:
                tx.insert_call_audit(AuditCall(invocation, "quota-probe", "quota_probe", provider=provider,
                                              timing={"v": 1, "done_ns": time_ns(),
                                                      "elapsed_us": round(elapsed_ms * 1000)}))
                output = {"v": 1, "stage": "quota_probe", "code": outcome}
                if reason is not None:
                    output["reason"] = reason
                tx.publish_call_audit(invocation, output, classification="failure" if outcome == "failed" else None)

    def _publish(self, key, catalog, result, started_utc, shared):
        # A catalog response can extend an existing shared time series locally.
        # Never republish it, or look up a different executable after the probe.
        previous = (self._visible_entry(key) if catalog and result.snapshot is not None
                    else self._entries.get(key, _Entry()))
        snapshot = result.snapshot or previous.snapshot
        observed = self._clock() if result.snapshot is not None else previous.observed
        expired = snapshot.expired_resets(started_utc) if snapshot is not None else frozenset()
        attempt = _Attempt(self.utc_clock().isoformat(), self._clock(), result.outcome, result.reason, expired)
        history, persisted = previous.history, previous.shared
        if shared:
            snapshot, history, persisted = shared.snapshot, shared.history, True
            observed -= max(0, (self.utc_clock() - shared.at).total_seconds())
        elif result.snapshot is not None:
            history, persisted = window_history(snapshot, previous.history), False
        entry = _Entry(snapshot, observed, attempt if catalog else previous.catalog, previous.directed if catalog else attempt,
                       history, persisted)
        self._entries = ({scope: old for scope, old in self._entries.items() if scope.provider != key.provider}
                         | {key: entry})

    def _run(self, key, probe, *, catalog, deadline, on_probe):
        acquired = catalog
        provider = key.provider
        try:
            if not acquired:
                acquired = _PROBE_SLOTS.acquire(timeout=max(0, deadline - monotonic()))
            if not acquired:
                return None
            with self._authorized(provider):
                if self._closing or self.route_key(provider) != key or monotonic() >= deadline:
                    return None
            started_utc, started = self.utc_clock().timestamp(), monotonic()
            try:
                result = probe()
            except Exception:
                if self.state is not None and on_probe is not None:
                    on_probe(provider, "failed", "transport_error", round((monotonic() - started) * 1000, 3))
                raise
            return self._complete(key, catalog=catalog, result=result, started_utc=started_utc, started=started,
                                  on_probe=on_probe)
        finally:
            if acquired:
                _PROBE_SLOTS.release()
            with self._condition:
                self._inflight.remove(key)
                self._condition.notify_all()

    def catalog_quota(self, key, probe, deadline, *, on_probe=None):
        if key is None or not self._take(key, catalog=True, deadline=deadline):
            return None
        try:
            return self._run(key, probe, catalog=True, deadline=deadline, on_probe=on_probe)
        except ToolError:
            # The policy may change after catalog I/O and before its optional quota read.
            return None

    def refresh(self, provider, *, on_probe=None, before_probe=None):
        budget = (AGY_QUOTA_SECONDS if provider == "agy" else
                  KIMI_QUOTA_SECONDS if provider == "kimi" else REFRESH_SECONDS)
        deadline = monotonic() + budget
        with self._authorized(provider):
            if provider not in NATIVE_SOURCES:
                return None
            route = self.routes[provider]
            key = self.route_key(provider)
        if key is None or not self._take(key, catalog=False, deadline=deadline):
            return None
        def probe():
            if before_probe is not None and key.program[0] is not None and path_failure(key.program[0]) is None:
                before_probe()
            try:
                return self._probe(route, key, deadline)
            except (TimeoutError, TimeoutExpired):
                return QuotaResult(reason="timeout")
            except (OSError, EOFError):
                return QuotaResult(reason="transport_error")
            except ValueError:
                return QuotaResult(reason="invalid_response")

        return self._run(key, probe, catalog=False,
                         deadline=deadline, on_probe=on_probe)

    def refresh_many(self, policy, providers=None, *, on_probe=None, before_probe=None):
        """Choose once, then reauthorize each route on both sides of native I/O."""
        names = tuple(dict.fromkeys(providers)) if providers is not None else tuple(
            name for name in NATIVE_QUOTA_PROVIDERS if self.allowed(policy, name))
        if not names:
            return {}
        started = monotonic()
        prepared = False
        lock = Lock()
        events = {}

        def prepare():
            nonlocal prepared
            with lock:
                if before_probe is not None and not prepared:
                    before_probe()
                    prepared = True

        def record(name, outcome, reason, _ms):
            with lock:
                events[name] = outcome, reason

        def one(name):
            try:
                self.check_route(policy, name)
                return self.refresh(name, on_probe=record if on_probe else None, before_probe=prepare)
            except ToolError as error:
                return error

        # Queue outside the per-probe timeout. The process-wide semaphore
        # remains authoritative across concurrent calls and catalog reads.
        with ThreadPoolExecutor(max_workers=min(len(names), _PROBE_LIMIT)) as workers:
            results = dict(zip(names, workers.map(one, names), strict=True))
        if events and on_probe:
            outcomes = {value[0] for value in events.values()}
            outcome = next(iter(outcomes)) if len(outcomes) == 1 else "partial"
            reason = next((events[name][1] for name in names if name in events and events[name][1]), None)
            on_probe(None, outcome, reason, round((monotonic() - started) * 1000, 3))
        return results

    def _probe(self, route, key, deadline):
        if route.family not in NATIVE_QUOTA_PROVIDERS:
            return QuotaResult(reason="unsupported", probed=False)
        cwd = key.cwd
        if route.family == "codex":
            from .codex_catalog import read_codex_quota

            return read_codex_quota(replace(route, path=key.program[0]), env=self.env, cwd=cwd, deadline=deadline)
        if path_failure(route.path) is not None:
            return QuotaResult(reason="program_unavailable", probed=False)
        timeout = max(0, deadline - monotonic())
        if route.family == "kimi":
            return probe_kimi_quota(route, env=self.env, timeout=timeout)
        if route.family == "agy":
            return probe_agy_quota(route.path, env={**self.env, "HOME": route.home}, cwd=cwd, timeout=timeout)
        return QuotaResult(reason="unsupported", probed=False)

    def _entry(self, provider, db=None):
        return self._visible_entry(self.route_key(provider), db)

    def _visible_entry(self, key, db=None):
        entry = self._entries.get(key, _Entry())
        if db is not None:
            shared = quota_cache.load(db, key)
        elif self.state is not None:
            with self.state.read() as read:
                shared = quota_cache.load(read, key)
        else:
            return entry
        if shared is None or (entry.snapshot and datetime.fromisoformat(entry.snapshot.observed_at) > shared.at):
            return entry
        if entry.shared and datetime.fromisoformat(entry.snapshot.observed_at) == shared.at:
            # Another writer may have invalidated the rate at the same time.
            # Preserve our monotonic freshness bound even when clocks drift.
            return replace(entry, snapshot=shared.snapshot, history=shared.history)
        age = (self.utc_clock() - shared.at).total_seconds()
        return replace(entry, snapshot=shared.snapshot, observed=self._clock() - age, history=shared.history, shared=True)

    def legacy_hint(self, policy, *, db=None):
        if not self.allowed(policy, "codex"):
            return None
        entry = self._entry("codex", db)
        if hint := codex_quota_hint(entry.snapshot):
            stale = (not 0 <= self._clock() - entry.observed < QUOTA_TTL_SECONDS
                     or bool(entry.snapshot.expired_resets(self.utc_clock().timestamp())))
            return {**hint, "stale": stale}
        return None

    def read(self, policy, recent_usage, providers, *, strict=False, db=None):
        if db is None and self.state is not None:
            with self.state.read() as db:
                return self.read(policy, recent_usage, providers, strict=strict, db=db)
        result = {}
        for provider in providers:
            if strict:
                self.check_route(policy, provider)
            elif not self.allowed(policy, provider):
                continue
            result[provider] = self.read_snapshot(provider, policy.budget.get(provider), recent_usage.get(provider, {}), db=db)
        return result

    def read_snapshot(self, provider, budget=None, recent_usage=None, *, db=None):
        """Project already authorized evidence without starting or waiting for any probe."""
        entry = self._entry(provider, db) if provider in NATIVE_SOURCES else _Entry()
        now = self.utc_clock()
        now_seconds = now.timestamp()
        native = entry.snapshot
        stale = native is not None and (not 0 <= self._clock() - entry.observed < QUOTA_TTL_SECONDS
                                        or datetime.fromisoformat(native.observed_at) > now)
        usable = native is not None and not stale and native.usable(now_seconds)
        snapshot = native
        no_windows = native is not None and not any(group.windows for group in native.groups)
        freshness = "unobserved"
        if native is not None:
            freshness = "fresh" if usable or (no_windows and not stale) else "stale"
        attempt = entry.last_attempt
        readback = {"quota_scope": "process_local", "age_seconds": None, "advice": "unknown"}
        if provider in NATIVE_SOURCES and (not usable or not native.complete or native.expired_resets(now_seconds)):
            readback["read"] = quota_read(provider)
        if not usable and budget is not None:
            snapshot = configured_quota(budget, recent_usage or {}, now.isoformat())
            freshness, stale = "fresh", False
        elif provider not in NATIVE_SOURCES:
            freshness = "unconfigured"
            readback["hint"] = (
                f"Set a rolling limit with chancery policy budget {provider} "
                "--state-dir <STATE_ROOT> --max-runs-5h N --apply, "
                "or use recent local usage when choosing a delegate."
            )
        if snapshot is None:
            return {
                "basis": "unconfigured" if freshness == "unconfigured" else "native_live",
                "source": NATIVE_SOURCES.get(provider), "observed_at": None, "freshness": freshness,
                "last_attempt": attempt.public() if attempt is not None else None,
                "groups": [], **readback,
            }
        observed = datetime.fromisoformat(snapshot.observed_at) if snapshot.observed_at is not None else None
        if snapshot is native and entry.shared:
            readback["quota_scope"] = "shared_modeb_cache"
        if observed is not None and observed <= now:
            readback["age_seconds"] = int((now - observed).total_seconds())
        report = {
            "basis": snapshot.basis, "source": snapshot.source, "observed_at": snapshot.observed_at,
            "freshness": freshness, "last_attempt": attempt.public() if attempt is not None else None,
            "groups": public_groups(snapshot, now_seconds, stale=stale,
                                    history=entry.history if snapshot is native else None), **readback,
        }
        report["advice"] = advice(g["advice"] for g in report["groups"])
        costs = (recent_usage or {}).get("cost_budget")
        if costs:
            report["cost_budget"] = costs
        if costs and snapshot is not native:
            group, = report["groups"]
            windows = costs["windows"].values()
            states = {row["state"] for row in windows}
            if group["windows"]:
                states.add(group["state"])
            group["complete"] = group["complete"] and not any(row["unpriced_or_unsettled"] for row in windows)
            group["state"] = next(key for key in ("exhausted", "low_remaining", "unknown", "ok") if key in states)
        if snapshot.source == NATIVE_SOURCES["codex"]:
            report.update(ordinary_usage_allowed=snapshot.ordinary_usage_allowed,
                          spend_control_reached=snapshot.spend_control_reached)
        return report
