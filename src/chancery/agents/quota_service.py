"""Read and refresh authorized quota observations for a native route."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass, replace
from datetime import UTC, datetime
import os
from pathlib import Path
from subprocess import TimeoutExpired
from threading import BoundedSemaphore, Condition, Lock, Thread
from time import monotonic, sleep, time_ns
from uuid import uuid4

from chancery.providers import NATIVE_QUOTA_PROVIDERS
from chancery.common import ToolError, utc_microseconds
from chancery.native.env import clean_child_env
from chancery.policy.config import INITIAL_POLICY, parse_policy
from chancery.policy.overrides import admission_view
from chancery.policy.selection import RouteBinding, check_provider_route
from chancery.state.modeb_store import AuditCall, ModeBState, StaleGenerationError

from . import provider_bindings, quota_cache, quota_history
from .codex_catalog import CODEX_LIVE_QUOTA_READ_SECONDS, CODEX_QUOTA_SECONDS
from .quota import (
    NATIVE_SOURCES, QuotaResult, QuotaSnapshot, advice, codex_quota_hint, configured_quota, public_groups,
    disputed_observation, quota_read, window_history,
)
from .quota_signals import QUOTA_TTL_SECONDS, AccountVetoes, Series
from .routes import path_failure, program_file_identity, resolve_program

AGY_QUOTA_SECONDS = 25.0
KIMI_QUOTA_SECONDS = 20.0
QUOTA_RETRY_SECONDS = 30
REFRESH_SECONDS = 18
_PROBE_BUDGETS = {"agy": AGY_QUOTA_SECONDS, "codex": CODEX_QUOTA_SECONDS, "kimi": KIMI_QUOTA_SECONDS}
MAX_PROBE_SECONDS = max(_PROBE_BUDGETS.values())


def probe_kimi_quota(*args, **kwargs):
    from .probe import probe_kimi_quota as _probe_kimi_quota

    return _probe_kimi_quota(*args, **kwargs)


def probe_agy_quota(*args, **kwargs):
    from .probe import probe_agy_quota as _probe_agy_quota

    return _probe_agy_quota(*args, **kwargs)


_POLICY_RETRY_SECONDS = .1
_PROBE_LIMIT = 3
_PROBE_SLOTS = BoundedSemaphore(_PROBE_LIMIT)
_IDENTITY_INVALIDATIONS = (
    "binding_generation_changed",
    "cc_switch_card_changed", "cc_switch_binding_missing", "subscription_tag_changed", "native_account_mismatch",
)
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
    started_utc: float
    fence: provider_bindings.CCProbeFence | None = None

    def public(self):
        return {"at": self.at, "outcome": self.outcome, "reason": self.reason}


@dataclass(frozen=True)
class _VetoMemory:
    binding: str
    epoch: int
    generation: int
    plan: str | None
    vetoes: AccountVetoes
    local: bool


@dataclass(frozen=True)
class _Entry:
    snapshot: QuotaSnapshot | None = None
    observed: float = 0.0
    catalog: _Attempt | None = None
    directed: _Attempt | None = None
    history: dict[tuple[str, str], Series] | None = None
    shared: bool = False
    conflict: bool = False
    transitions: dict | None = None
    scope: quota_history.Scope | None = None
    binding_changed: bool = False
    invalidation_reason: str | None = None

    @property
    def last_attempt(self):
        return max((item for item in (self.directed, self.catalog) if item is not None),
                   key=lambda item: item.finished, default=None)


def _reconcile(previous, current):
    """Select the meter and merge control watermarks independently on every path."""
    a, b = previous.snapshot, current.snapshot
    if not a or not b or not previous.scope or not previous.scope.matches(current.scope):
        return current
    entry = _select_meter(previous, current)
    # A simultaneous catalog disagreement must still be adjudicated as a tie.
    if (previous.scope.plan_changed(current.scope.plan) and not entry.conflict
            or a.vetoes is None and b.vetoes is None):
        return entry
    controls = a.vetoes or b.vetoes
    if a.vetoes is not None and b.vetoes is not None:
        controls = a.vetoes.merge(b.vetoes)
    return replace(entry, snapshot=replace(entry.snapshot, vetoes=controls))


def _select_meter(previous, current):
    a, b = previous.snapshot, current.snapshot
    left, right = datetime.fromisoformat(a.observed_at), datetime.fromisoformat(b.observed_at)
    if left > right:
        return replace(previous, catalog=current.catalog, directed=current.directed)
    if left < right:
        return current
    if previous.shared and current.shared:
        # The durable writer already resolved ties and invalidated disputed rates.
        # Keep the monotonic freshness bound even when wall clocks drift.
        return replace(current, observed=previous.observed)
    plan_conflict = a.observed_plan is not None and b.observed_plan not in (None, a.observed_plan)
    controls_match = (a.ordinary_usage_allowed == b.ordinary_usage_allowed
                      and a.spend_control_reached == b.spend_control_reached)
    if not previous.conflict and a.groups == b.groups and not plan_conflict and controls_match:
        return current
    snapshot, history = disputed_observation(a, b)
    return replace(current, snapshot=snapshot, history=history, shared=False, conflict=True)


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
        self._vetoes = {}
        self._inflight = set()
        self._bg_threads = set()
        self._bg_providers = set()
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
            policy = self._read_policy() if self._read_policy else parse_policy(INITIAL_POLICY)
            self.check_route(policy, provider)
            if not persist or self._cache_target is None:
                yield None, policy
                return
        from chancery.policy.store import POLICY_LEASE, policy_read

        with ExitStack() as stack:
            state = self.state
            if state is None:
                # The CLI only opens a writer after a successful directed probe.
                root, generation = self._cache_target
                try:
                    state = stack.enter_context(ModeBState.open(root, expected_generation=generation))
                except StaleGenerationError as exc:
                    raise ToolError("quota_unobserved", "State generation changed.", reason="route_mismatch") from exc
            deadline = monotonic() + _POLICY_RETRY_SECONDS
            while (lease := state.leases.try_acquire("policy", POLICY_LEASE)) is None:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise ToolError("policy_unavailable", "The active policy is busy.", reason="policy_busy")
                sleep(min(.01, remaining))
            with lease:
                with policy_read(state) as (snapshot, db):
                    policy = admission_view(snapshot, db).document
                    self.check_route(policy, provider)
                yield state, policy

    def stop(self):
        with self._condition:
            self._closing = True
            self._condition.notify_all()
            threads = tuple(self._bg_threads)
        deadline = monotonic() + 2.0
        for thread in threads:
            remaining = deadline - monotonic()
            if remaining <= 0:
                break
            thread.join(remaining)

    def _record_vetoes(self, key, scope, snapshot, *, local):
        """Track verified account-control watermarks independently of meter generation."""
        if not scope or not snapshot:
            return
        plan = snapshot.observed_plan
        existing = self._vetoes.get(key)
        same = (existing is not None and (existing.binding, existing.epoch) == (scope.binding, scope.epoch)
                and (scope.generation == existing.generation
                     or (existing.local and scope.generation == existing.generation - 1 and plan is None)))
        switched = same and existing.plan is not None and plan not in (None, existing.plan)
        if same and not switched:
            vetoes = existing.vetoes.merge(snapshot.vetoes) if snapshot.vetoes is not None else existing.vetoes
            still_local = existing.local and (local or scope.generation < existing.generation)
            updated = _VetoMemory(scope.binding, scope.epoch, max(existing.generation, scope.generation),
                                  plan or existing.plan, vetoes, still_local)
        elif snapshot.vetoes is not None:
            updated = _VetoMemory(scope.binding, scope.epoch, scope.generation, plan, snapshot.vetoes, local)
        else:
            updated = None
        others = {route: mem for route, mem in self._vetoes.items() if route.provider != key.provider}
        self._vetoes = others | ({key: updated} if updated is not None else {})

    def _apply_vetoes(self, key, entry):
        """Overlay active account vetoes onto any compatible meter for the same binding."""
        mem = self._vetoes.get(key)
        if not mem or not entry.snapshot or not entry.scope or entry.binding_changed:
            return entry
        if (mem.binding, mem.epoch) != (entry.scope.binding, entry.scope.epoch):
            return entry
        plan = entry.snapshot.observed_plan
        if mem.plan is not None and plan not in (None, mem.plan):
            return entry
        same_gen = entry.scope.generation == mem.generation
        predecessor = mem.local and entry.scope.generation == mem.generation - 1 and plan is None
        if not (same_gen or predecessor):
            return entry
        vetoes = mem.vetoes
        if (entry.scope.plan_us is not None and mem.plan is not None
                and entry.scope.plan not in (None, mem.plan)):
            floor = entry.scope.plan_us
            vetoes = vetoes.merge(AccountVetoes((floor, 0), (floor, 0)))
        if entry.snapshot.vetoes is not None:
            vetoes = vetoes.merge(entry.snapshot.vetoes)
        if entry.shared and vetoes != mem.vetoes:
            self._vetoes = {**self._vetoes, key: replace(mem, vetoes=vetoes)}
        active = any(vetoes.deadlines_at(utc_microseconds(self.utc_clock())))
        observed_plan = plan or (mem.plan if active else None)
        return replace(entry, snapshot=replace(entry.snapshot, vetoes=vetoes, observed_plan=observed_plan))

    def _attempt_entry(self, key, scope, *, catalog):
        """Match both the cooldown and a failed attempt to the last verified observation."""
        entry = self._entries.get(key, _Entry())
        if not scope or not entry.scope or scope.matches(entry.scope):
            return entry
        # The local catalog can already be on the new plan while the durable
        # head still describes its predecessor. Recheck the original evidence.
        if (catalog and self.state and entry.snapshot and not entry.shared
                and entry.scope.binding == scope.binding and entry.scope.epoch == scope.epoch
                and entry.scope.generation == scope.generation + 1):
            with self.state.read() as db:
                target, _ = quota_history.target_scope(db, key.provider, quota_cache.cache_key(key),
                                                       scope.binding, entry.snapshot)
            if entry.scope.matches(target):
                return entry
        return _Entry()

    @staticmethod
    def _due(entry, *, catalog, now, utc_now, pending=False, min_interval=QUOTA_TTL_SECONDS, fence=None):
        last = entry.catalog if catalog else entry.directed
        snapshot = entry.snapshot
        resets = snapshot.expired_resets(utc_now) if snapshot is not None else frozenset()
        if last is not None and last.fence is not None and fence is not None and last.fence != fence:
            return True
        if last is not None:
            interval = QUOTA_TTL_SECONDS if last.reason == "method_unsupported" else QUOTA_RETRY_SECONDS
            # A failed reader may have seen the expired window only in the shared cache.
            # Only a reset after this attempt began can bypass its cooldown.
            if now - last.finished < interval and not any(reset > last.started_utc for reset in resets):
                return False
        # Retry an unconfirmed plan's active block after the normal attempt
        # cooldown. A healthy, complete meter still uses its full TTL.
        if pending and snapshot.vetoes and any(snapshot.vetoes.deadlines_at(int(utc_now * 1_000_000))):
            return True
        if snapshot is None or resets or now - entry.observed >= min_interval:
            return True
        return not snapshot.complete and now - entry.observed >= QUOTA_RETRY_SECONDS

    def _take(self, key, *, catalog, deadline, watch_due=False, scope=None,
              nonblocking=False, min_interval=QUOTA_TTL_SECONDS, visible=None, binding_id=None,
              opportunistic=False):
        with self._condition:
            while key in self._inflight and not catalog and not nonblocking and not self._closing:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(remaining)
            if self._closing or key in self._inflight or monotonic() >= deadline:
                return False
            if self.route_key(key.provider) != key:
                return False
            # A competing probe may have established the durable generation while we waited.
            fence = self._capture_cc_binding(key.provider)
            entry = self._attempt_entry(key, scope, catalog=catalog)
            if not catalog and visible is not None:
                if visible.invalidation_reason == "cc_switch_payg_mode":
                    return False
                same_binding = binding_id is None or (entry.scope is not None and entry.scope.binding == binding_id)
                if visible.binding_changed:
                    if visible.invalidation_reason in _IDENTITY_INVALIDATIONS:
                        failed_directed = (entry.directed if same_binding and entry.directed is not None
                                           and entry.directed.outcome == "failed" else None)
                        entry = _Entry(directed=failed_directed, scope=entry.scope if failed_directed else None)
                    else:
                        entry = entry if same_binding else _Entry()
                else:
                    merged = visible if entry.snapshot is None else (
                        _reconcile(entry, visible) if visible.snapshot is not None else entry
                    )
                    if same_binding:
                        directed = max((a for a in (entry.directed, merged.directed) if a is not None),
                                       key=lambda a: a.finished, default=None)
                        catalog_att = max((a for a in (entry.catalog, merged.catalog) if a is not None),
                                          key=lambda a: a.finished, default=None)
                        entry = replace(merged, directed=directed, catalog=catalog_att)
                    else:
                        entry = merged
            pending = catalog and scope is not None and entry.scope is not None and not scope.matches(entry.scope)
            if not watch_due and not self._due(entry, catalog=catalog, now=self._clock(), pending=pending,
                                                utc_now=self.utc_clock().timestamp(), min_interval=min_interval, fence=fence):
                return False
            if (catalog or opportunistic) and not _PROBE_SLOTS.acquire(blocking=False):
                return False
            self._inflight.add(key)
            return True

    def _capture_cc_binding(self, provider) -> provider_bindings.CCProbeFence:
        if self.state is not None:
            with self.state.read() as db:
                return provider_bindings.capture_cc_probe_fence(
                    db, provider, state_root_id=self.state.generation.state_root_id,
                )
        if self._cache_target is not None:
            from chancery.policy.store import inspect_policy_state

            root, generation = self._cache_target
            return inspect_policy_state(
                root, lambda _, db: provider_bindings.capture_cc_probe_fence(
                    db, provider, state_root_id=generation.state_root_id,
                ),
            )
        return provider_bindings.capture_cc_probe_fence(None, provider)

    def _complete(self, key, *, catalog, result, started_utc, started, on_probe, binding_id, expected,
                  expected_cc_fence):
        provider = key.provider
        closing = False
        try:
            directed = not catalog and result.probed and result.snapshot is not None
            persist = directed or (catalog and result.snapshot is not None)
            with self._authorized(provider, persist=persist) as (state, policy):
                if expected:
                    self._check_binding(policy, key, expected, catalog=catalog)
                publish = (self.route_key(provider) == key and result.program in (None, key.program)
                           and quota_history.binding_id(policy, key) == binding_id)
                if publish:
                    with self._condition:
                        closing = self._closing
                        publish = not closing
                        if publish:
                            shared = (quota_cache.merge(
                                state, key, result.snapshot, policy=policy,
                                clock=self.utc_clock, expected=expected,
                                expected_cc_fence=expected_cc_fence,
                            ) if directed and state else None)
                            if catalog and state and result.snapshot is not None:
                                expected_cc_fence = quota_cache.reconcile_catalog(
                                    state, key, result.snapshot, policy=policy, expected=expected,
                                    expected_cc_fence=expected_cc_fence,
                                )
                            if result.snapshot is not None and result.snapshot.observed_account_id is not None:
                                result = replace(result, snapshot=replace(result.snapshot, observed_account_id=None))
                            if catalog and expected_cc_fence != self._capture_cc_binding(provider):
                                raise ToolError("quota_unobserved", "Provider binding changed.", reason="route_mismatch")
                            self._publish(key, catalog, result, started_utc, shared, policy, expected, expected_cc_fence)
        except ToolError:
            if expected:
                raise
            publish = False
        if result.snapshot is not None and result.snapshot.observed_account_id is not None:
            result = replace(result, snapshot=replace(result.snapshot, observed_account_id=None))
        if (closing or self._closing) and on_probe is None:
            return None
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

    def _publish(self, key, catalog, result, started_utc, shared, policy, expected, fence):
        # A catalog response can extend an existing shared time series locally.
        # Never republish it, or look up a different executable after the probe.
        if catalog:
            previous = (self._visible_entry(key, policy=policy, apply_vetoes=False) if result.snapshot is not None
                        else self._attempt_entry(key, expected.scope, catalog=True))
        else:
            previous = self._entries.get(key, _Entry())
        inherited_plan = None
        if catalog and result.snapshot is None:
            scope = previous.scope or expected.scope
        elif shared:
            scope = shared.scope
        elif catalog and result.snapshot and self.state:
            with self.state.read() as db:
                scope, _ = quota_history.target_scope(db, key.provider, quota_cache.cache_key(key),
                                                      expected.scope.binding, result.snapshot)
            if (result.snapshot.observed_plan is None and previous.scope and not previous.shared
                    and not scope.matches(previous.scope)):
                verified = self._attempt_entry(key, expected.scope, catalog=True)
                if verified.scope and verified.scope.matches(previous.scope):
                    scope = verified.scope
                    inherited_plan = scope.plan
        elif expected:
            scope = expected.scope
            if result.snapshot and result.snapshot.observed_plan:
                scope = replace(scope, plan=result.snapshot.observed_plan)
        else:
            generation = self.state.generation if self.state else self._cache_target[1] if self._cache_target else None
            epoch = generation.install_epoch if generation else 0
            binding = quota_history.binding_id(policy, key)
            plan = result.snapshot.observed_plan if result.snapshot else None
            scope = quota_history.Scope(binding, epoch, plan=plan)
            if previous.scope and (previous.scope.binding, previous.scope.epoch) == (binding, epoch):
                scope = replace(previous.scope, plan=plan or previous.scope.plan)
        if not previous.scope or not previous.scope.matches(scope):
            previous = _Entry()
        snapshot = result.snapshot or previous.snapshot
        if snapshot is not None and snapshot.observed_account_id is not None:
            snapshot = replace(snapshot, observed_account_id=None)
        observed = self._clock() if result.snapshot is not None else previous.observed
        if shared and shared.binding_generation is not None:
            fence = replace(fence, binding_generation=shared.binding_generation)
        attempt = _Attempt(self.utc_clock().isoformat(), self._clock(), result.outcome, result.reason, started_utc, fence)
        history, persisted = previous.history, previous.shared
        if shared:
            snapshot, history, persisted = shared.snapshot, shared.history, True
            observed -= max(0, (self.utc_clock() - shared.at).total_seconds())
        elif result.snapshot is not None:
            if inherited_plan is not None:
                snapshot = replace(snapshot, observed_plan=inherited_plan)
            snapshot = snapshot.track_controls()
            history, persisted = window_history(snapshot, previous.history), False
        if result.snapshot is None:
            entry = (replace(previous, catalog=attempt, scope=scope) if catalog else
                     replace(previous, directed=attempt, scope=scope))
        else:
            entry = _Entry(snapshot, observed, attempt if catalog else previous.catalog,
                           previous.directed if catalog else attempt, history, persisted, scope=scope)
            entry = _reconcile(previous, entry)
            self._record_vetoes(key, scope, entry.snapshot, local=not entry.shared)
        if not self.state and not self._cache_target and not catalog and result.snapshot:
            from .quota_alerts import advance
            from .subscriptions import alert_bindings

            snapshot = entry.snapshot
            points = tuple(s.points[-1] for s in entry.history.values())
            sample = quota_history.Sample(utc_microseconds(datetime.fromisoformat(snapshot.observed_at)),
                                          0, 0, (), points)
            bindings = alert_bindings(policy, key.provider, key.binding.route_id, scope.plan)
            blocked = snapshot.vetoes and any(snapshot.vetoes.deadlines_at(sample.us))
            transitions = advance(key.provider, policy.quota_alert, quota_cache.cache_key(key), sample,
                                  previous.transitions or {}, bindings=bindings, blocked=blocked)
            entry = replace(entry, transitions=transitions)
        self._entries = ({scope: old for scope, old in self._entries.items() if scope.provider != key.provider}
                         | {key: entry})

    def _run(self, key, probe, *, catalog, deadline, on_probe, expected=None,
             slot_held=False, acquire_slot=True):
        acquired = catalog or slot_held
        provider = key.provider
        try:
            if acquire_slot and not acquired:
                acquired = _PROBE_SLOTS.acquire(timeout=max(0, deadline - monotonic()))
            if acquire_slot and not acquired:
                return None
            with self._authorized(provider) as (_, policy):
                if expected:
                    self._check_binding(policy, key, expected, catalog=catalog)
                binding_id = quota_history.binding_id(policy, key)
                if self._closing or self.route_key(provider) != key or monotonic() >= deadline:
                    return None
            fence = self._capture_cc_binding(provider)
            if fence.mode_hint == "payg":
                return QuotaResult(reason="cc_switch_payg_mode", probed=False)
            started_utc, started = self.utc_clock().timestamp(), monotonic()
            try:
                result = probe()
            except Exception:
                if self.state is not None and on_probe is not None:
                    on_probe(provider, "failed", "transport_error", round((monotonic() - started) * 1000, 3))
                raise
            return self._complete(key, catalog=catalog, result=result, started_utc=started_utc, started=started,
                                  on_probe=on_probe, binding_id=binding_id, expected=expected,
                                  expected_cc_fence=fence)
        finally:
            if acquired:
                _PROBE_SLOTS.release()
            with self._condition:
                self._inflight.remove(key)
                self._condition.notify_all()

    def catalog_quota(self, key, probe, deadline, *, on_probe=None):
        if key is None:
            return None
        try:
            expected = self._probe_binding(key)
            if not self._take(key, catalog=True, deadline=deadline, scope=expected.scope):
                return None
            return self._run(key, probe, catalog=True, deadline=deadline, on_probe=on_probe, expected=expected)
        except ToolError:
            # The policy may change after catalog I/O and before its optional quota read.
            return None

    def _probe_binding(self, key):
        with self._authorized(key.provider) as (state, policy):
            with state.read() if state else nullcontext(None) as db:
                return quota_cache.ProbeBinding.capture(db, key, policy)

    def _check_binding(self, policy, key, expected, *, db=None, catalog=False):
        if (not catalog and not policy.quota_alert.enabled) or key != self.route_key(key.provider):
            raise ToolError("quota_unobserved", "Probe binding changed.", reason="route_mismatch")
        with self.state.read() if self.state and db is None else nullcontext(db) as read:
            expected.verify(read, key, policy)

    def watch_refresh(self, provider, *, expected=None):
        """Fence the original registration across lease acquisition, probe and publication."""
        if expected is None:
            expected = self._probe_binding(self.route_key(provider))
        key, binding = expected.route, expected.scope.binding
        if self.state is None:
            return self.refresh(provider, expected=expected)
        lease = self.state.leases.try_acquire("host", "quota-refresh:" + quota_cache.cache_key(key))
        if lease is None:
            return None
        with lease:
            from chancery.policy.store import policy_read
            from .quota_alerts import account_block, watch_status
            from .subscriptions import alert_bindings

            with policy_read(self.state) as (snapshot, db):
                policy = admission_view(snapshot, db).document
                self.check_route(policy, provider)
                self._check_binding(policy, key, expected, db=db)
                visible = self._visible_entry(key, db, policy=policy, apply_vetoes=False)
                if visible.invalidation_reason == "cc_switch_payg_mode":
                    return None
                report, head, transitions = self.alert_evidence(provider, policy, db)
                now = utc_microseconds(self.utc_clock())
                fence = provider_bindings.capture_cc_probe_fence(db, provider)
                if quota_cache.watch_cooling(db, key, binding, self.state.generation.install_epoch, now,
                                             head.us if head else 0, QUOTA_TTL_SECONDS, fence=fence):
                    return None
                if head:
                    from .subscription_tags import active_tag_map

                    scopes = alert_bindings(policy, provider, self.binding.route_id, report.get("binding_plan"),
                                            active_tags=active_tag_map(db, (provider,), include_quarantined=True,
                                                                       route_id=self.binding.route_id))
                    status = watch_status(provider, policy.quota_alert, head, transitions, scopes,
                                          account_block(report), now_us=now)
                    interval = {"rebuild": 0, "partial": QUOTA_RETRY_SECONDS, "complete": QUOTA_TTL_SECONDS}[status]
                    if 0 <= now - head.us < interval * 1_000_000:
                        return None
            # The shared head and retry record above are authoritative. A
            # rejected probe can leave a complete but unusable local meter.
            result = self.refresh(provider, expected=expected)
            if result:
                # A usable raw response can be rejected by the durable merge,
                # e.g. after a clock step. Only the accepted cut ends retry backoff.
                with self._authorized(provider) as (state, current):
                    with state.read() as db:
                        self._check_binding(current, key, expected, db=db)
                        _, accepted, _ = self.alert_evidence(provider, current, db)
                    if not result.snapshot or accepted is None:
                        # Publishing the first (even expired) meter can establish a new
                        # binding generation. Cool down the generation we actually wrote.
                        local = self._entries.get(key)
                        if (result.snapshot and local and local.snapshot and local.directed
                                and local.snapshot.observed_at == result.snapshot.observed_at
                                and local.scope and local.scope.matches(expected.scope)):
                            fence = local.directed.fence
                        delay = QUOTA_TTL_SECONDS if result.reason == "method_unsupported" else QUOTA_RETRY_SECONDS
                        quota_cache.record_watch_failure(state, key, binding, self.utc_clock(), delay, fence=fence)
            return result

    def stale_providers(self, policy, providers=None, *, db=None, min_interval=QUOTA_TTL_SECONDS,
                        observed_stale_only=False):
        """Return permitted native quota providers whose visible cache is unobserved, stale, or incomplete."""
        candidates = dict.fromkeys(providers) if providers is not None else NATIVE_QUOTA_PROVIDERS
        now, utc_now = self._clock(), self.utc_clock().timestamp()
        due = []
        for name in candidates:
            if name not in NATIVE_QUOTA_PROVIDERS or not self.allowed(policy, name):
                continue
            key = self.route_key(name)
            if key is None or key.program[0] is None or path_failure(key.program[0]) is not None:
                continue
            with self._condition:
                if self._closing or key in self._inflight or (observed_stale_only and name in self._bg_providers):
                    continue
                local = self._entries.get(key, _Entry())
            binding = quota_history.binding_id(policy, key)
            entry = self._visible_entry(key, db, policy=policy, apply_vetoes=False)
            if entry.invalidation_reason == "cc_switch_payg_mode":
                continue
            # Passive reads must not start a cold probe or retry a still-fresh partial meter.
            if observed_stale_only:
                if entry.snapshot is None:
                    continue
                if now - entry.observed < min_interval and not entry.snapshot.expired_resets(utc_now):
                    continue
            same_local = local.scope is not None and local.scope.binding == binding
            if entry.binding_changed:
                if entry.invalidation_reason in _IDENTITY_INVALIDATIONS:
                    # Discard a successful attempt from the previous card/tag so the newly selected
                    # subscription refreshes immediately, while keeping a recent failed attempt for backoff.
                    failed_directed = (local.directed if same_local and local.directed is not None
                                       and local.directed.outcome == "failed" else None)
                    entry = _Entry(directed=failed_directed, scope=local.scope if failed_directed else None)
                else:
                    entry = (_Entry(directed=local.directed, catalog=local.catalog, scope=local.scope)
                             if same_local else _Entry())
            elif entry.directed is None and local.directed is not None and same_local:
                entry = replace(entry, directed=local.directed)
            fence = (provider_bindings.capture_cc_probe_fence(db, name) if db is not None
                     else self._capture_cc_binding(name))
            if observed_stale_only and db is not None and self.state is not None:
                latest_us = (utc_microseconds(datetime.fromisoformat(entry.snapshot.observed_at))
                             if entry.snapshot is not None else 0)
                if quota_cache.watch_cooling(db, key, binding, self.state.generation.install_epoch,
                                             utc_microseconds(self.utc_clock()), latest_us, QUOTA_TTL_SECONDS,
                                             fence=fence):
                    continue
            if self._due(entry, catalog=False, now=now, utc_now=utc_now, min_interval=min_interval, fence=fence):
                due.append(name)
        return tuple(due)

    def schedule_stale_refresh(self, policy, providers=None, *, db=None):
        """Refresh previously observed, expired meters without waiting for native I/O."""
        for name in self.stale_providers(policy, providers, db=db, observed_stale_only=True):
            self.schedule_post_turn(name)

    def observe_after_turn(self, provider, *, live_probe=None, min_interval=None, timeout=None):
        """Natural post-turn quota observation for any subscription provider, bounded by shared cooldown."""
        if provider not in NATIVE_QUOTA_PROVIDERS:
            return None
        interval = (60.0 if live_probe is not None else QUOTA_TTL_SECONDS) if min_interval is None else min_interval
        opportunistic = live_probe is None
        try:
            key = self.route_key(provider)
            if key is None:
                return None
            lease = (self.state.leases.try_acquire("host", "quota-refresh:" + quota_cache.cache_key(key))
                     if opportunistic and self.state is not None else nullcontext())
            if lease is None:
                return None
            with lease:
                with self._authorized(provider) as (state, policy):
                    route = self.routes[provider]
                    key = self.route_key(provider)
                    if key is None:
                        return None
                    current_binding = quota_history.binding_id(policy, key)
                    with state.read() if state is not None else nullcontext(None) as db:
                        if not self.stale_providers(policy, (provider,), db=db, min_interval=interval):
                            return None
                        visible = self._visible_entry(key, db, policy=policy, apply_vetoes=False)
                        fence = (provider_bindings.capture_cc_probe_fence(db, provider)
                                 if db is not None else self._capture_cc_binding(provider))
                        if opportunistic and db is not None and self.state is not None:
                            latest_us = (utc_microseconds(datetime.fromisoformat(visible.snapshot.observed_at))
                                         if visible.snapshot is not None else 0)
                            if quota_cache.watch_cooling(db, key, current_binding, self.state.generation.install_epoch,
                                                         utc_microseconds(self.utc_clock()), latest_us,
                                                         QUOTA_TTL_SECONDS, fence=fence):
                                return None
                    previous = self._entries.get(key)
                    changed = previous and previous.scope and previous.scope.binding != current_binding
                budget = CODEX_LIVE_QUOTA_READ_SECONDS if live_probe is not None else _PROBE_BUDGETS[provider]
                deadline = monotonic() + (budget if timeout is None else min(budget, timeout))
                if not self._take(key, catalog=False, deadline=deadline, watch_due=bool(changed),
                                  nonblocking=True, min_interval=interval, visible=visible,
                                  binding_id=current_binding, opportunistic=opportunistic):
                    return None

                def probe():
                    try:
                        if live_probe is not None:
                            return live_probe(route, key, deadline)
                        return self._probe(route, key, deadline)
                    except (TimeoutError, TimeoutExpired):
                        return QuotaResult(reason="timeout")
                    except (OSError, EOFError):
                        return QuotaResult(reason="transport_error")
                    except ValueError:
                        return QuotaResult(reason="invalid_response")

                result = self._run(key, probe, catalog=False, deadline=deadline, on_probe=None,
                                   slot_held=opportunistic, acquire_slot=opportunistic)
                if opportunistic and result is not None and not result.snapshot and self.state is not None:
                    delay = QUOTA_TTL_SECONDS if result.reason == "method_unsupported" else QUOTA_RETRY_SECONDS
                    quota_cache.record_watch_failure(
                        self.state, key, current_binding, self.utc_clock(), delay, fence=fence,
                    )
                return result
        except Exception:
            # Post-turn observation must never disrupt a completed or settled task.
            return None

    def schedule_post_turn(self, provider, *, min_interval=None, timeout=None):
        """Run non-blocking post-turn observation on a tracked background thread."""
        if provider not in NATIVE_QUOTA_PROVIDERS:
            return False

        def runner():
            try:
                self.observe_after_turn(provider, min_interval=min_interval, timeout=timeout)
            finally:
                with self._condition:
                    self._bg_providers.discard(provider)
                    self._bg_threads.discard(thread)

        thread = Thread(target=runner, name=f"quota-post-turn-{provider}", daemon=True)
        with self._condition:
            if self._closing or provider in self._bg_providers:
                return False
            self._bg_providers.add(provider)
            self._bg_threads.add(thread)
            try:
                thread.start()
            except BaseException:
                self._bg_threads.discard(thread)
                self._bg_providers.discard(provider)
                raise
        return True

    def refresh(self, provider, *, on_probe=None, before_probe=None, expected=None, nonblocking=False):
        deadline = monotonic() + _PROBE_BUDGETS.get(provider, REFRESH_SECONDS)
        with self._authorized(provider) as (state, policy):
            if provider not in NATIVE_SOURCES:
                return None
            route = self.routes[provider]
            key = self.route_key(provider)
            previous = self._entries.get(key)
            current_binding = quota_history.binding_id(policy, key) if key is not None else None
            changed = (previous and previous.scope and previous.scope.binding != current_binding)
            visible = None
            if key is not None and state is not None:
                with state.read() as db:
                    visible = self._visible_entry(key, db, policy=policy, apply_vetoes=False)
            elif nonblocking and key is not None:
                visible = self._visible_entry(key, None, policy=policy, apply_vetoes=False)
            if visible is not None and visible.invalidation_reason == "cc_switch_payg_mode":
                return QuotaResult(reason="cc_switch_payg_mode", probed=False)
        if state is None and self._cache_target is not None:
            if self._capture_cc_binding(provider).mode_hint == "payg":
                return QuotaResult(reason="cc_switch_payg_mode", probed=False)
        pass_visible = visible if (nonblocking or (visible is not None and visible.binding_changed)) else None
        if key is None or not self._take(key, catalog=False, deadline=deadline,
                                         watch_due=bool(changed) or expected is not None and self.state is not None,
                                         scope=expected.scope if expected else None, nonblocking=nonblocking,
                                         visible=pass_visible, binding_id=current_binding):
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

        return self._run(key, probe, catalog=False, deadline=deadline, on_probe=on_probe, expected=expected)

    def refresh_many(self, policy, providers=None, *, on_probe=None, before_probe=None, nonblocking=False):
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
                return self.refresh(name, on_probe=record if on_probe else None, before_probe=prepare,
                                    nonblocking=nonblocking)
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

    def _visible_entry(self, key, db=None, *, policy=None, apply_vetoes=True):
        entry = self._entries.get(key, _Entry())
        if key is None:
            return entry
        if db is None and self.state is not None:
            from chancery.policy.store import policy_read

            with policy_read(self.state) as (snapshot, read):
                return self._visible_entry(key, read, policy=policy or snapshot.document, apply_vetoes=apply_vetoes)
        if policy is None and db is not None and self.state is not None:
            from chancery.policy.store import load_policy_snapshot

            policy = load_policy_snapshot(self.state.root, db).document
        if db is not None:
            inv_reason = provider_bindings.check_quota_binding_invalidation(
                db, key.provider, quota_cache.cache_key(key), route_id=key.binding.route_id, policy=policy,
            )
            if inv_reason is not None:
                # A failed first probe has no durable qbind. Keep its diagnostic
                # only on the same authorized binding, never the invalidated meter.
                failed = None
                if (inv_reason == "cc_switch_binding_missing" and policy is not None
                        and entry.directed and entry.directed.outcome == "failed"
                        and entry.scope and entry.scope.binding == quota_history.binding_id(policy, key)
                        and entry.directed.fence == provider_bindings.capture_cc_probe_fence(db, key.provider)):
                    failed = entry.directed
                return _Entry(directed=failed, binding_changed=True, invalidation_reason=inv_reason)
        shared = quota_cache.load(db, key) if db is not None else None
        if policy is not None:
            binding = quota_history.binding_id(policy, key)
            if entry.scope and entry.scope.binding != binding:
                entry = _Entry(binding_changed=True)
            if shared:
                # A newer catalog can already describe the next account or
                # plan while the last durable observation is its predecessor.
                if entry.scope and not entry.shared and not entry.scope.matches(shared.scope):
                    try:
                        target, _ = quota_history.target_scope(db, key.provider, quota_cache.cache_key(key),
                                                               binding, entry.snapshot)
                    except ToolError:
                        return _Entry(binding_changed=True)
                    if entry.scope.matches(target):
                        return self._apply_vetoes(key, entry) if apply_vetoes else entry
                if not shared.scope or shared.scope.binding != binding:
                    return _Entry(binding_changed=True)
        if shared is None:
            return self._apply_vetoes(key, entry) if apply_vetoes else entry
        snapshot = replace(shared.snapshot, observed_plan=shared.head_plan)
        age = (self.utc_clock() - shared.at).total_seconds()
        current = replace(entry, snapshot=snapshot, observed=self._clock() - age,
                          history=shared.history, shared=True, conflict=False, scope=shared.scope, binding_changed=False)
        reconciled = _reconcile(entry, current)
        return self._apply_vetoes(key, reconciled) if apply_vetoes else reconciled

    def projection_history(self, provider, report, policy, db, now):
        """Join only observations from the same route, read cut and native snapshot."""
        key = self.route_key(provider)
        if report.get("diagnostic") == "conflict":
            return quota_history.History(diagnostic="conflict")
        missing = quota_history.History(diagnostic="snapshot_mismatch")
        if not key or not all(key.program):
            return missing
        if db is None:
            snap = self._visible_entry(key).snapshot
            if snap and snap.observed_at == report.get("observed_at"):
                return quota_history.History(plan=snap.observed_plan, bucket=snap.plan_bucket)
            return missing
        evidence = quota_history.read(db, provider, quota_cache.cache_key(key),
                                      quota_history.binding_id(policy, key), now)
        if evidence.diagnostic:
            return evidence
        # A catalog observation can supersede the shared cache in this process.
        # It has no durable binding, even if the two meters look identical.
        if report.get("quota_scope") != "shared_modeb_cache" or not evidence.latest:
            return missing if report.get("observed_at") or evidence.latest else evidence
        shared = quota_cache.load(db, key)
        if (not shared or shared.snapshot.observed_at != report.get("observed_at")
                or utc_microseconds(shared.at) != evidence.latest.us):
            return missing
        points = tuple(series.points[-1] for series in window_history(shared.snapshot).values())
        return evidence if points == evidence.latest.points else missing

    def legacy_hint(self, policy, *, db=None):
        if not self.allowed(policy, "codex"):
            return None
        entry = self._visible_entry(self.route_key("codex"), db, policy=policy)
        if not entry.conflict and (hint := codex_quota_hint(entry.snapshot)):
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
            result[provider] = self.read_snapshot(provider, policy.budget.get(provider), recent_usage.get(provider, {}),
                                                  db=db, policy=policy)
            result[provider]["pricing"] = policy.pricing.public((provider,))
        return result

    def alert_evidence(self, provider, policy, db):
        """Read native evidence only. Never infer a durable binding from a process-local catalog."""
        key = self.route_key(provider)
        entry = self._visible_entry(key, db, policy=policy)
        if entry.binding_changed:
            return {"diagnostic": "binding_changed"}, None, {}
        report = self.read_snapshot(provider, db=db, alert_entry=entry)
        if not entry.snapshot or report["freshness"] != "fresh" or entry.conflict:
            return report, None, {}
        if db is None and self.state is None and self._cache_target is None:
            if not entry.scope or entry.scope.binding != quota_history.binding_id(policy, key):
                return {"diagnostic": "binding_changed"}, None, {}
            return {**report, "binding_plan": entry.scope.plan}, None, entry.transitions or {}
        if not entry.shared or db is None:
            # A verified catalog veto may block admission immediately, but a
            # local observation never establishes shared quota or a transition.
            if (entry.scope and db is not None and (report.get("ordinary_usage_allowed") is False
                                                    or report.get("spend_control_reached") is True)):
                return {**report, "binding_plan": entry.snapshot.observed_plan or entry.scope.plan}, None, {}
            return {"diagnostic": "snapshot_mismatch"}, None, {}
        latest, alerts, reason, plan = quota_history.alert_head(
            db, provider, quota_cache.cache_key(key), quota_history.binding_id(policy, key), entry.snapshot)
        if not reason and entry.snapshot.observed_plan:
            plan = entry.snapshot.observed_plan
        return ({"diagnostic": reason} if reason else {**report, "binding_plan": plan}), latest, alerts

    def read_snapshot(self, provider, budget=None, recent_usage=None, *, db=None, alert_entry=None, policy=None):
        """Project already authorized evidence without starting or waiting for any probe."""
        entry = alert_entry or (self._visible_entry(self.route_key(provider), db, policy=policy)
                                if provider in NATIVE_SOURCES else _Entry())
        now = self.utc_clock()
        now_seconds = now.timestamp()
        native, veto_until = entry.snapshot.controls_at(utc_microseconds(now)) if entry.snapshot else (None, 0)
        stale = False
        if native is not None:
            age = self._clock() - entry.observed
            fresh = 0 <= age <= QUOTA_TTL_SECONDS if alert_entry else 0 <= age < QUOTA_TTL_SECONDS
            stale = not fresh or datetime.fromisoformat(native.observed_at) > now
        usable = native is not None and not stale and native.usable(now_seconds)
        snapshot = native
        no_windows = native is not None and not any(group.windows for group in native.groups)
        freshness = "unobserved"
        if native is not None:
            freshness = "fresh" if usable or (no_windows and not stale) else "stale"
        attempt = entry.last_attempt
        readback = {"quota_scope": "process_local", "age_seconds": None, "advice": "unknown"}
        if entry.conflict:
            readback["diagnostic"] = "conflict"
        if (provider in NATIVE_SOURCES and entry.invalidation_reason != "cc_switch_payg_mode"
                and (not usable or not native.complete or native.expired_resets(now_seconds))):
            readback["read"] = quota_read(provider)
        if not usable and budget is not None and not veto_until:
            snapshot = configured_quota(budget, recent_usage or {}, now.isoformat())
            freshness, stale = "fresh", False
        elif provider not in NATIVE_SOURCES:
            freshness = "unconfigured"
            readback["hint"] = (
                f"Set a rolling limit with chancery policy budget {provider} "
                "--state-dir <STATE_ROOT> --max-runs-5h N --apply, "
                "or use recent local usage when choosing a delegate."
            )
        if usage_cost := (recent_usage or {}).get("usage_cost"):
            readback["usage_cost"] = usage_cost
        if snapshot is None:
            extra = {"reason": entry.invalidation_reason} if entry.invalidation_reason else {}
            return {
                "basis": "unconfigured" if freshness == "unconfigured" else "native_live",
                "source": NATIVE_SOURCES.get(provider), "observed_at": None, "freshness": freshness,
                "last_attempt": attempt.public() if attempt is not None else None,
                "groups": [], **extra, **readback,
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
            if veto_until:
                report["account_veto_until_us"] = veto_until
        return report
