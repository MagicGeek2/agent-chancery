"""Task admission, control and bounded observations across providers."""

from concurrent.futures import wait as wait_futures
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import replace
from heapq import heappop, heappush
from inspect import signature
import json
import os
from pathlib import Path
import sqlite3
import sys
from threading import Condition, Event, Lock, Thread
import time
from weakref import WeakMethod

from chancery.agents import PROBE_REASONS
from chancery.agents.routes import path_failure, resolve_program
from chancery.api.caller_sessions import bind_task, scheduling_caller
from chancery.codex_permissions import check_permission_mismatch, permission_refusal
from chancery.common import ToolError, dumps, fingerprint, utc_now
from chancery.native import NativeError, compose_prompt
from chancery.native.process import ProcessExit, stop_owned_process
from chancery.permissions import respond as permission_replies
from chancery.policy.presentation import capacity_error
from chancery.policy.selection import (
    RouteBinding, allowed_permissions, check_provider_delegation, check_provider_route, check_saved_selection, permission_default,
    resolve_permissions, resolve_selection,
)
from chancery.policy.store import load_policy_snapshot
from chancery.state import StateError, _flock_try, _open_private, write_busy
from chancery.state import retirement as retirement_files, task_claims
from chancery.state.policy_file import policy_lock
from chancery.state.v026 import AdmissionKey, AdmissionRecord, OperationRef
from chancery.state.v026_notifications import notifications
from chancery.state.v026_schema import ensure_native_terminal_index
from chancery.state.v026_scheduling import clear_pause
from chancery.state.v026_store import admissions, observations as state_observations
from chancery.usage.schema import ensure_usage_queue
from . import reads
from .control_refs import with_operation
from .controller import Controller, ControllerRetired, PersistenceFailed
from .deferred_writes import DeferredWrites
from .process_recovery import (
    PROCESS_ALIVE, PROCESS_EXIT_RECHECK, PROCESS_EXIT_UNVERIFIED,
    original_process, process_exit_due, record_process_exit, retain_capacity, settle_unavailable_operations,
    unavailable_writer_exits,
)
from .recovery import NATIVE_RECOVERY_UNAVAILABLE, claim_is_writer, held_claim, recovery_observation
from .retirement import RetirementRecovery
from .records import (
    ACP_RECOVERY_REASONS, PENDING_CONTROL, action_binding, add_action, arm_close, attachments, by_action, by_scope, close_action,
    delivery, finish_observation, has_steer_storage, new_id, new_operation, operation_close, operation_row,
    pending_codex_answers, pending_interaction, prompt_action, set_outcome, task_recovery_pending, task_row, transition_action, turn_row,
    unconfirmed_codex_turns, update_task_head,
)


# Give foreground admission room for a writer that outlasts the ordinary
# five-second SQLite timeout, within the host's default tool-call window.
_ADMISSION_WRITE_TIMEOUT = 10
_CONTROL_RECEIPT_TIMEOUT = 30
_FINAL_WAIT_READ_SECONDS = .25
_FOREGROUND_ADMISSION = frozenset({"dispatch", "followup", "steer", "cancel"})


def _dispatch_key(provider, workspace, instruction, request_key, context, model, constraints, reasoning_effort,
                  permissions, label, progress_interval_seconds, nested_delegation):
    options = {key: value for key, value in (
        ("label", label), ("progress_interval_seconds", progress_interval_seconds),
    ) if value is not None}
    selected = {key: value for key, value in (permissions or {}).items() if value != "native"}
    if selected:
        options["permissions"] = selected
    normalized = os.path.normpath(os.path.abspath(os.path.expanduser(workspace)))
    data = {"workspace": normalized, "instruction": instruction, "context": context, "model": model, **options}
    if provider in {"dsh", "codex"}:
        data["reasoning_effort"] = reasoning_effort
    if provider == "dsh":
        data["constraints"] = constraints
    legacy = fingerprint(data) if provider != "agy" and (provider != "kimi" or reasoning_effort is None) else None
    data = {**data, "permissions": permissions or None, "reasoning_effort": reasoning_effort}
    if nested_delegation == "deny":
        data["nested_delegation"] = "deny"
        legacy = None
    return AdmissionKey(provider, "dispatch", request_key, fingerprint(data), 2, legacy), normalized, options


def _followup_key(provider, task_id, instruction, request_key, model, reasoning_effort):
    data = {"task_id": task_id, "instruction": instruction}
    if model is None and reasoning_effort is None:
        return AdmissionKey(provider, "followup", request_key, fingerprint(data), 1)
    data.update(model=model, reasoning_effort=reasoning_effort)
    return AdmissionKey(provider, "followup", request_key, fingerprint(data), 2)


class _AdmissionBudget:
    def __init__(self, started):
        self.started = started / 1e9
        self.writer_reached = Event()

    def remaining(self, seconds):
        return max(0, self.started + seconds - time.monotonic())


class TaskService:
    def __new__(cls, state=None, settings=None, **_options):
        from chancery.state.modeb_store import ModeBState

        if cls is TaskService and isinstance(state, ModeBState):
            from .modeb import ModeBTaskService

            return object.__new__(ModeBTaskService)
        return object.__new__(cls)

    def __init__(self, state, settings, *, clock=time.monotonic):
        self.state, self.settings, self.clock = state, settings, clock
        self.admission_store = admissions
        self.evidence_store = state_observations
        self.instance_id = new_id()
        self.stopped = Event()
        self.usage_wake = Event()
        self.native_observer = None
        self._changed = Condition()
        self._version = 0
        self._controllers = {}
        self._finalizing = set()
        self._registry = Lock()
        self._capacity_settlement = Lock()
        self._recovery_ready = Event()
        self._recovery_work = Condition(self._registry)
        self._recoveries = []
        self._pending_recoveries = {}
        self._codex_answer_timers = {}
        self._codex_public_probes = {}
        self._writes_without_receipt = {}
        self.codex_observations = None
        try:
            ensure_native_terminal_index(state)
            ensure_usage_queue(state)
            with self.state.read() as db:
                self.steering_available = has_steer_storage(db)
                # Startup recovery handles older answers. Capture the cursor
                # before it takes its snapshot and before starting workers.
                terminal_rowid = db.execute("SELECT coalesce(max(rowid),0) FROM v026_native_terminal").fetchone()[0]
            if self.steering_available:
                if not settings.get("agent_routes"):
                    from chancery.agents.routes import resolve_routes

                    settings["agent_routes"] = resolve_routes(settings, include_agy=True)
                settings.setdefault("agent_programs", {})
            with ExitStack() as startup:
                self._unsubscribe = state.changes.subscribe(self.changed)
                startup.callback(self._unsubscribe)
                self.deferred_writes = DeferredWrites(self.changed, self._log_recovery_failure)
                startup.callback(self.deferred_writes.close, 1)
                self.retirements = RetirementRecovery(self, terminal_rowid=terminal_rowid)
                startup.callback(self.retirements.close, 1)
                live_request = WeakMethod(self.live_request)
                self._recovery_worker = Thread(target=self._recover_orphans, name="chancery-recovery", daemon=True)
                self._recovery_worker.start()
                self.state.live_request = live_request
                startup.pop_all()
        except BaseException:
            self.stop_observing()
            raise

    def concurrency(self):
        with self._registry:
            return {"owned_tasks": len(self._controllers)}

    def sample_native(self, now):
        with self._registry:
            controllers = tuple(self._controllers.values())
        deadlines = (controller.sample_native(now) for controller in controllers)
        return min((due for due in deadlines if due is not None), default=None)

    def controller(self, task_id):
        with self._registry:
            return self._controllers.get(task_id)

    def live_request(self, db, item):
        if self.stopped.is_set():
            return None, "original_native_connection_unobservable"
        return reads.live_request(self, db, item)

    def released(self, controller):
        scope = controller.retirement_scope()
        sealed_key = None
        with ExitStack() as files:
            receipt, directory_fd = None, None
            if scope is not None:
                try:
                    controller.guard.verify()
                    directory_fd = files.enter_context(retirement_files.directory(self.state.store, create=True))
                    receipt = files.enter_context(retirement_files.prepare(
                        directory_fd, self.state.retirement_generation, self.instance_id, controller.guard.identity, **scope,
                    ))
                except (OSError, ValueError, StateError) as exc:
                    self.retirements.report(exc, controller.task_id)
            with self._registry:
                if receipt is not None:
                    try:
                        controller.guard.verify()
                    except StateError as exc:
                        self.retirements.report(exc, controller.task_id)
                        receipt = None
                released_at = utc_now() if controller.guard.close() else None
                if self._controllers.get(controller.task_id) is controller:
                    del self._controllers[controller.task_id]
                self._finalizing.add(controller)
            if receipt is not None and released_at is not None:
                try:
                    receipt.seal(directory_fd, released_at)
                    sealed_key = receipt.key
                    controller.retirement_receipt = directory_fd, receipt
                    controller.finish_released_retirement(released_at)
                except (OSError, ValueError, StateError, ToolError, sqlite3.Error) as exc:
                    self.retirements.report(exc, controller.task_id)
                finally:
                    controller.retirement_receipt = None
        if sealed_key is not None:
            self.retirements.submit(sealed_key)
        if released_at is not None:
            self._complete_local_release(controller, released_at)
        self.changed()
        return released_at

    def _complete_local_release(self, controller, released_at):
        try:
            legacy = getattr(controller, "evidence_store", None) is None
            if not legacy:
                with self.state.read() as db:
                    task = task_row(db, controller.task_id)
                    close = self._local_close(db, task)
                    if task["owner_epoch"] != controller.epoch or close is None or close["native_state"] != "pending":
                        return
            with self.state.write() as db:
                task = task_row(db, controller.task_id)
                if task["owner_epoch"] == controller.epoch and legacy:
                    ref = OperationRef(task["provider"], task["task_id"], task["current_operation_id"])
                    facts = json.loads(task["head_json"])
                    released = facts.get("resources_released") is True and facts.get("transport_open") is not True
                    state_observations.record_retirement(db, ref, {
                        "owner_epoch": controller.epoch, "state": "closed" if released else "unconfirmed",
                        "write_released_at": released_at, "evidence": self._evidence(ref, owner_epoch=controller.epoch),
                    })
                if task["owner_epoch"] == controller.epoch and (closing := self._local_close(db, task)):
                    if closing["native_state"] == "pending":
                        ref = OperationRef(task["provider"], task["task_id"], task["current_operation_id"])
                        state_observations.record_close(db, ref, "unconfirmed", self._evidence(ref))
        except (ToolError, OSError, sqlite3.Error, StateError):
            # Teardown may follow a failed admission or a concurrent shutdown.
            # The absence of a receipt leaves resource closure unconfirmed.
            pass

    def release_finished(self, controller):
        with self._registry:
            self._finalizing.discard(controller)

    def retain_write(self, action, status):
        with self._registry:
            self._writes_without_receipt[action["action_id"]] = (action["attempt_no"], status)

    def known_write(self, action):
        with self._registry:
            attempt, status = self._writes_without_receipt.get(action["action_id"], (None, None))
            return status if attempt == action["attempt_no"] else None

    def changed(self):
        with self._changed:
            self._version += 1
            self._changed.notify_all()

    def _change_version(self):
        with self._changed:
            return self._version

    def _await_change(self, version, remaining):
        with self._changed:
            self._changed.wait_for(lambda: self._version != version or self.stopped.is_set(),
                                   max(0, remaining))

    def stop_observing(self):
        self.stopped.set()
        self.usage_wake.set()
        self._recovery_ready.set()
        with self._recovery_work:
            self._recovery_work.notify_all()
        if self.codex_observations is not None:
            self.codex_observations.stop()
        self.changed()

    def close(self):
        self.stop_observing()
        self._unsubscribe()
        with self._registry:
            controllers = list(self._controllers.values())
            finalizing = list(self._finalizing)
        for ctrl in controllers:
            ctrl.stop()
        deadline = self.clock() + 3
        for ctrl in controllers + finalizing:
            ctrl.join_after_stop(max(0, deadline-self.clock()))
        self.deferred_writes.close(max(0, deadline-self.clock()))
        self.retirements.close(max(0, deadline-self.clock()))
        self._recovery_worker.join(max(0, deadline-self.clock()))
        if self.codex_observations is not None:
            self.codex_observations.join(max(0, deadline-self.clock()))

    def schedule_recovery(self, task_id, *, codex_turn_id=None, public_answer=False):
        if self.stopped.is_set():
            return
        with self.state.read() as db:
            task = task_row(db, task_id)
            if self.history_limitation(db, task):
                return
        self._schedule_recovery(task_id, codex_turn_id=codex_turn_id, public_answer=public_answer)

    def _schedule_recovery(self, task_id, *, codex_turn_id=None, public_answer=False):
        with self._recovery_work:
            if self.stopped.is_set():
                return
            if public_answer:
                self._codex_public_probes.setdefault(task_id, set()).add(codex_turn_id)
            if ctrl := self._controllers.get(task_id):
                if codex_turn_id is not None:
                    from .codex_controller import CodexController

                    if isinstance(ctrl, CodexController) and ctrl.schedule_observation(codex_turn_id):
                        return
                if not ctrl.stopping:
                    return
            if task_id not in self._pending_recoveries:
                self._queue_recovery(task_id, 0)

    def codex_answer_requested(self, task_id, turn_id, *, consume=False):
        with self._registry:
            turns = self._codex_public_probes.get(task_id)
            if not turns or turn_id not in turns:
                return False
            if consume:
                turns.remove(turn_id)
                if not turns:
                    del self._codex_public_probes[task_id]
            return True

    def _public_codex_probe_still_due(self, task_id):
        from chancery.state import codex_observation

        with self._registry:
            requested = set(self._codex_public_probes.get(task_id, ()))
        if not requested:
            return False
        with self.state.read() as db:
            now = codex_observation.time()
            return any(turn["turn_id"] in requested and codex_observation.delay_until_due(db, turn, now, public=True) == 0
                       for turn in pending_codex_answers(db, task_id))

    def schedule_codex_answer_recovery(self, task_id, *, minimum=0.0, delay=None):
        from math import inf
        from chancery.state import codex_observation

        if self.stopped.is_set():
            return
        try:
            with self.state.read() as db:
                if self.history_limitation(db, task_row(db, task_id)):
                    delay = inf
                elif delay is None:
                    now = codex_observation.time()
                    delay = min((codex_observation.delay_until_due(db, turn, now)
                                 for turn in pending_codex_answers(db, task_id)), default=inf)
        except (OSError, sqlite3.Error, StateError) as exc:
            self._log_recovery_failure(exc, task_id)
            delay = codex_observation.FIRST_DELAY
        with self._recovery_work:
            if delay == inf:
                self._codex_answer_timers.pop(task_id, None)
                return
            due = self.clock() + max(minimum, delay)
            existing = self._codex_answer_timers.get(task_id, inf)
            if due < existing and not self.stopped.is_set():
                self._codex_answer_timers[task_id] = due
                heappush(self._recoveries, (due, task_id, -1))
                self._recovery_work.notify()

    def start_recovery(self):
        self._recovery_ready.set()

    def recovery_status(self, task):
        task_id = task["task_id"]
        with self._registry:
            pending = self._pending_recoveries.get(task_id)
            if ctrl := self._controllers.get(task_id):
                future = getattr(ctrl, "recovery", None)
                if future is not None and not future.done():
                    return {**(pending or {"state": "in_progress", "reason": "recovery_in_progress"}),
                            "owner_id": self.instance_id}
                if not ctrl.stopping:
                    return None
            return recovery_observation(self.state, task, queued=pending)

    def _queue_recovery(self, task_id, attempt, reason="recovery_in_progress"):
        delay = min(0.25 * 2 ** min(attempt - 1, 7), 30.0) if attempt else 0
        self._pending_recoveries[task_id] = {"state": "in_progress", "reason": reason}
        heappush(self._recoveries, (self.clock() + delay, task_id, attempt))
        self._recovery_work.notify()

    def _recover_on_start(self):
        with self.state.read() as db:
            saved_steers = self.steering_available and db.execute("SELECT 1 FROM v025_steer LIMIT 1").fetchone() is not None
            if saved_steers:
                from . import codex_steering

                for task_id in codex_steering.repair_tasks(db):
                    self.schedule_steering_repair(task_id)
        with self.state.read() as db:
            stale = dict.fromkeys(row["task_id"] for row in db.execute("""
                SELECT t.task_id FROM task t JOIN operation o ON o.operation_id=t.current_operation_id
                WHERE t.owner_id IS NOT NULL OR t.active_operation_id IS NOT NULL
                   OR (json_extract(o.outcome_json,'$.state')='unknown'
                       AND json_extract(o.outcome_json,'$.observation_end_basis.local_end.reason') IN (?,?))
                UNION ALL SELECT task_id FROM codex_task WHERE owner_id IS NOT NULL OR active_operation_id IS NOT NULL
                   OR json_type(head_json,'$.pending_item_bindings')='object'
                """, ACP_RECOVERY_REASONS))
            answer_tasks = {turn["task_id"] for turn in pending_codex_answers(db)}
            stale.update(dict.fromkeys(turn["task_id"] for turn in unconfirmed_codex_turns(db)))
            if saved_steers:
                stale.update(dict.fromkeys(turn["task_id"] for turn in codex_steering.pending_turns(db)))
            for row in db.execute("""
                SELECT task_id FROM operation WHERE json_extract(outcome_json,'$.capacity_hold_reason') IN (?,?,?)
                UNION SELECT task_id FROM codex_operation
                    WHERE json_extract(outcome_json,'$.capacity_hold_reason') IN (?,?,?)
                """, PROCESS_EXIT_RECHECK * 2):
                task = task_row(db, row["task_id"])
                current = operation_row(db, task["current_operation_id"], task["provider"])
                if process_exit_due(db, task, current):
                    stale[row["task_id"]] = None
        for task_id in stale:
            self._schedule_recovery(task_id)
        for task_id in answer_tasks - stale.keys():
            self.schedule_codex_answer_recovery(task_id)

    def schedule_steering_repair(self, task_id):
        from .codex_projection import repair_saved_steering

        self.deferred_writes.submit(
            ("steering", task_id), lambda: repair_saved_steering(self.state, (task_id,), timeout=0.25),
        )

    @staticmethod
    def _log_recovery_failure(exc, task_id=None):
        error = exc.__cause__ if isinstance(exc, PersistenceFailed) else exc
        code = getattr(error, "sqlite_errorcode", 0) & 0xff
        if code in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
            reason = "recovery_storage_busy"
        elif isinstance(error, ToolError):
            reason = error.details.get("reason", error.code)
        elif isinstance(error, NativeError):
            reason = error.origin
        else:
            reason = "task_recovery_failed"
        try:
            print(dumps({"event": "task_recovery_failed", "task_id": task_id, "reason": reason}), file=sys.stderr, flush=True)
        except (OSError, ValueError):
            pass
        return reason

    @staticmethod
    def _log_retirement_failure(exc, task_id=None):
        if isinstance(exc, retirement_files.InvalidRetirement):
            reason = str(exc)
        else:
            reason = getattr(exc, "strerror", None) or getattr(exc, "sqlite_errorname", None) or type(exc).__name__
        try:
            print(dumps({"event": "retirement_recovery_failed", "task_id": task_id, "reason": reason}),
                  file=sys.stderr, flush=True)
        except (OSError, ValueError):
            pass

    def _recover_orphans(self):
        self._recovery_ready.wait()
        while not self.stopped.is_set():
            try:
                self._recover_on_start()
                break
            except (OSError, sqlite3.Error, StateError, ToolError) as exc:
                self._log_recovery_failure(exc)
                self.stopped.wait(0.25)
        while not self.stopped.is_set():
            with self._recovery_work:
                self._recovery_work.wait_for(lambda: self._recoveries or self.stopped.is_set())
                if self.stopped.is_set():
                    break
                due, task_id, attempt = self._recoveries[0]
                if (delay := due - self.clock()) > 0:
                    self._recovery_work.wait(delay)
                    continue
                heappop(self._recoveries)
                timed_answer = attempt == -1
                if timed_answer:
                    if self._codex_answer_timers.get(task_id) != due:
                        continue
                    del self._codex_answer_timers[task_id]
                    if task_id in self._controllers:
                        continue
                    if task_id in self._pending_recoveries:
                        continue
                    self._pending_recoveries[task_id] = {
                        "state": "in_progress", "reason": "recovery_in_progress",
                    }
                    attempt = 0
            ctrl, reason = None, None
            try:
                with self.state.read() as db:
                    task = task_row(db, task_id)
                    limitation = self.history_limitation(db, task)
                if limitation:
                    with self._capacity_settlement:
                        reason = self._settle_local(task, reason=limitation)
                elif not self.retirements.replay_current(task) or self._recovery_needed_after_retirement(task_id):
                    ctrl = self._claim(task_id, recovering=True)
                    if recovery := getattr(ctrl, "recovery", None):
                        recovery.result()
            except Exception as exc:
                if ctrl is not None:
                    ctrl.stop()
                    ctrl.join_after_stop(1)
                if isinstance(exc, ToolError) and getattr(exc, "native_access_blocked", False):
                    # Policy changed after dequeueing. Reuse the guarded local
                    # settlement now that the failed claim has been released.
                    try:
                        with self._capacity_settlement:
                            reason = self._settle_local(task, reason=exc.details.get("reason", exc.code))
                    except (OSError, sqlite3.Error, StateError, ToolError) as error:
                        reason = self._log_recovery_failure(error, task_id)
                elif not isinstance(exc, ToolError) or exc.code not in {"owner_conflict", "task_not_found"}:
                    reason = self._log_recovery_failure(exc, task_id)
                elif exc.code == "owner_conflict":
                    try:
                        # A retiring controller may still hold the task lock
                        # without having reserved this public probe.
                        if self._public_codex_probe_still_due(task_id):
                            reason = "owner_release_pending"
                    except (OSError, sqlite3.Error, StateError) as read_error:
                        reason = self._log_recovery_failure(read_error, task_id)
            with self._recovery_work:
                if reason and not self.stopped.is_set():
                    self._queue_recovery(task_id, attempt + 1, reason)
                else:
                    self._pending_recoveries.pop(task_id, None)
                    if ctrl is None:
                        self._codex_public_probes.pop(task_id, None)
            if not reason and (timed_answer or ctrl is None or ctrl.stopping):
                self.schedule_codex_answer_recovery(task_id, minimum=0.5)
            self.changed()

    def _recovery_needed_after_retirement(self, task_id):
        # An old owner can appear in the startup snapshot just before its
        # release is replayed. Keep the already queued business recovery work.
        with self.state.read() as db:
            task = task_row(db, task_id)
            if task["owner_id"] is not None or task["active_operation_id"] is not None:
                return True
            provider = task["provider"]
            op = operation_row(db, task["current_operation_id"], provider)
            if process_exit_due(db, task, op):
                return True
            if provider != "codex":
                outcome = json.loads(op["outcome_json"])
                end = (outcome.get("observation_end_basis") or {}).get("local_end") or {}
                return outcome.get("state") == "unknown" and end.get("reason") in ACP_RECOVERY_REASONS
            from . import codex_steering

            return bool(json.loads(task["head_json"]).get("pending_item_bindings")
                        or pending_codex_answers(db, task_id) or unconfirmed_codex_turns(db, task_id)
                        or self.steering_available and codex_steering.pending_turns(db, task_id))

    def _claim(self, task_id, *, for_followup=False, recovering=False):
        if self.stopped.is_set():
            raise ToolError("recovery_unavailable", "Service is stopping", task_id=task_id)
        with self._registry:
            with self.state.read() as db:
                task = task_row(db, task_id)
                self._check_native_access(db, task, check_selection=not for_followup)
            pending = None if recovering else self._pending_recoveries.get(task_id)
            if ctrl := self._controllers.get(task_id):
                future = getattr(ctrl, "recovery", None)
                if not recovering and future is not None and not future.done():
                    raise self._recovery_in_progress(task_id, {
                        **(pending or {"state": "in_progress", "reason": "recovery_in_progress"}),
                        "owner_id": self.instance_id,
                    })
                if pending is not None and ctrl.stopping:
                    raise self._recovery_in_progress(task_id, pending)
                if recovering and ctrl.stopping:
                    raise ToolError("recovery_unavailable", "The previous controller is releasing the task",
                                    task_id=task_id, reason="owner_release_pending")
                return ctrl
            guard = self._try_claim_lock(task)
            if guard is None:
                conflict = self._retirement_conflict(task_id)
                if not recovering and conflict["reason"] in {"recovery_in_progress", "owner_release_pending"}:
                    raise ToolError("recovery_unavailable", "The original task is being recovered or released",
                                    task_id=task_id, **conflict)
                raise ToolError("owner_conflict", "Another process owns the original task", task_id=task_id,
                                **conflict)
            if pending is not None:
                guard.close()
                raise self._recovery_in_progress(task_id, pending)
            try:
                ctrl = self._new_controller(task["provider"], task_id, guard, epoch=None,
                                            defer_takeover_observation=for_followup)
                ctrl.background_recovery = recovering
                ctrl.defer_selection_check = for_followup and task["active_operation_id"] is None
                ctrl.recovery = self._start_controller(ctrl, lambda: self._takeover(ctrl, task["provider"]))
            except BaseException:
                guard.close()
                raise
            return ctrl

    def _try_task_lock(self, task):
        task_id = task["task_id"]
        identity = json.loads(task["head_json"]).get("lock_identity")
        try:
            return self.state.try_task_lock(task_id, identity)
        except (StateError, OSError) as exc:
            raise ToolError("recovery_unavailable", "Original task lock cannot be verified",
                            task_id=task_id, reason="task_lock_identity_unavailable") from exc

    def _try_claim_lock(self, task):
        task_id = task["task_id"]
        identity = json.loads(task["head_json"]).get("lock_identity")
        try:
            claim = task_claims.reserve(self.state.root, task_id, identity, owner_id=self.instance_id)
        except (OSError, StateError) as exc:
            raise ToolError("recovery_unavailable", "Could not publish the task claimant",
                            task_id=task_id, reason="task_claim_unavailable") from exc
        if claim is None:
            return None
        guard = None
        try:
            guard = self._try_task_lock(task)
            if guard is not None:
                guard.attach_claim(claim)
                return guard
        except BaseException:
            if guard is not None:
                guard.close()
            claim.close()
            raise
        claim.close()
        return None

    @staticmethod
    def _recovery_in_progress(task_id, pending):
        return ToolError("recovery_unavailable", "The original task is being recovered", task_id=task_id,
                         reason="recovery_in_progress", recovery=pending)

    def _check_recovery(self, task, *, operation_id=None):
        if pending := self.recovery_status(task):
            error = self._recovery_in_progress(task["task_id"], pending)
            raise with_operation(error, operation_id) if operation_id is not None else error

    def _retirement_conflict(self, task_id):
        with self.state.read() as db:
            task = task_row(db, task_id)
            claim = held_claim(self.state, task)
            writer = claim_is_writer(self.state, task, claim)
            receipt = state_observations.retirement(db, task["provider"], task_id)
            if ((claim is not None and not writer) or task_recovery_pending(task)):
                owner_id = claim["owner_id"] if claim is not None else task["owner_id"]
                return {"reason": "recovery_in_progress",
                        "recovery": {"state": "in_progress", "reason": "recovery_in_progress", "owner_id": owner_id},
                        **({"retirement": receipt} if receipt is not None else {})}
        in_flight = writer and task["active_operation_id"] is not None
        if receipt is None:
            reason = "original_operation_in_flight" if in_flight else "owner_release_pending"
            return {"reason": reason}
        if receipt["write_released_at"] is not None and receipt["owner_epoch"] == task["owner_epoch"]:
            reason = "task_lock_held_after_retirement"
        elif receipt["state"] == "waiting" and receipt["owner_epoch"] == task["owner_epoch"]:
            reason = "retirement_in_progress"
        elif in_flight:
            reason = "original_operation_in_flight"
        else:
            reason = "owner_release_pending"
        return {"reason": reason, "retirement": receipt}

    def _takeover(self, ctrl, provider):
        with self.state.read() as db:
            task = task_row(db, ctrl.task_id)
            self._check_native_access(db, task, check_selection=not getattr(ctrl, "defer_selection_check", False))
        ctrl.takeover()
        table = "codex_task" if provider == "codex" else "task"
        # Recovery may already have attached to an original turn. Keep that
        # observer while the marker waits for a writer, without rerunning takeover.
        with ctrl._storage_write() as db:
            db.execute(f"""
                UPDATE {table} SET head_json=json_remove(head_json,'$.recovery_owner_epoch'),revision=revision+1
                WHERE task_id=? AND owner_id=? AND owner_epoch=?
            """, (ctrl.task_id, self.instance_id, ctrl.epoch))

    def _new_controller(self, provider, task_id, guard, *, epoch, defer_takeover_observation=False):
        if provider != "codex":
            return Controller(self, task_id, guard, epoch=epoch)
        from .codex_controller import CodexController
        from .observations import CodexObservationBudget

        # Controller creation holds the registry lock. An overlapping stop
        # either sees this budget or has already set the stop event.
        if self.codex_observations is None:
            self.codex_observations = CodexObservationBudget(self.clock)
            if self.stopped.is_set():
                self.codex_observations.stop()
        managed = {"evidence_store": self.evidence_store} if "evidence_store" in signature(CodexController).parameters else {}
        return CodexController(self, task_id, guard, epoch=epoch,
                               defer_takeover_observation=defer_takeover_observation, **managed)

    @staticmethod
    def _begin(controller, operation, audit, selection):
        if operation["provider"] == "codex" and getattr(controller, "evidence_store", None) is not None:
            return controller.begin(operation["operation_id"], audit, settings_plan=selection["settings"])
        return controller.begin(operation["operation_id"], audit)

    @staticmethod
    def _set_execution_slots(controller, policy):
        if (pause := getattr(controller, "pause", None)) is not None:
            pause.enabled = bool(policy and policy.concurrency is not None)

    def _start_controller(self, ctrl, first):
        self._controllers[ctrl.task_id] = ctrl
        try:
            return ctrl.start(first)
        except Exception:
            self._controllers.pop(ctrl.task_id, None)
            raise

    def _failed_launch(self, operation, audit):
        ref = OperationRef(operation["provider"], operation["task_id"], operation["operation_id"])
        with self.state.write() as db:
            prompt = prompt_action(db, ref.operation_id, ref.provider)
            if prompt["phase"] != "intent":
                return
            code = "controller_start_failed"
            message = "The admitted controller could not start"
            diagnostic = {"origin": "controller_start", "code": code, "operation_id": ref.operation_id,
                          "turn_id": None, "native_record_ref": None, "message": message}
            finish_observation(db, ref.operation_id, "failed", "controller_start", diagnostic=diagnostic,
                               provider=ref.provider)
            evidence = self._evidence(ref, source=prompt["action_id"])
            self.evidence_store.record_not_sent(db, ref, {**evidence, "reason": "controller_start"})
            notifications.publish(db, {
                "binding": evidence["binding"], "kind": "start_failed", "revision": prompt["action_id"],
                "recorded_at": evidence["observed_at"],
                "facts": {"reason": "controller_start", "state": "failed", "prompt_terminal": False,
                          "prompt_write": "not_written", "write_status": "not_written", "diagnostic": {"code": code}},
            })
            audit.record_error("controller_start", code, message)
        if ref.provider != "codex":
            self.usage_wake.set()

    def _with_controller(self, ctrl, run, *, for_followup=False, read_reply=None, audit=None):
        budget = getattr(audit, "admission_budget", None)

        def after_takeover(owner):
            if recovery := getattr(owner, "recovery", None):
                if budget is not None and not wait_futures(
                    (recovery,), timeout=budget.remaining(_ADMISSION_WRITE_TIMEOUT),
                ).done:
                    def finish_recovery(future):
                        if future.exception() is not None:
                            owner.stop()
                        elif for_followup and hasattr(owner, "schedule_takeover_observation"):
                            owner.schedule_takeover_observation()

                    recovery.add_done_callback(finish_recovery)
                    raise self._admission_timeout(audit)
                try:
                    recovery.result()
                except Exception:
                    owner.stop()
                    raise
            return self._await_action(owner.post(lambda: run(owner)), audit)

        try:
            return after_takeover(ctrl)
        except ControllerRetired as exc:
            # A committed receipt can be read while the old writer retains the lock.
            if read_reply is not None and (reply := read_reply()) is not None:
                return reply
            ctrl.thread.join(2)
            if self.stopped.is_set():
                raise
            if read_reply is not None and (reply := read_reply()) is not None:
                return reply
            if ctrl.thread.is_alive():
                details = self._retirement_conflict(ctrl.task_id)
                if details:
                    raise ToolError(exc.code, str(exc), task_id=ctrl.task_id, **details) from exc
                raise
            new = self._claim(ctrl.task_id, for_followup=for_followup)
            return after_takeover(new)

    def call(self, tool, args, audit):
        if tool in _FOREGROUND_ADMISSION:
            audit.admission_budget = _AdmissionBudget(audit.started)
        if tool in ("dispatch", "followup", "steer", "status", "wait"):
            return getattr(self, tool)(audit=audit, **args)
        if tool == "tasks":
            return reads.tasks_page(self, audit=audit, **args)
        if tool == "result":
            with audit.measure("native_read"):
                return reads.result(self, audit, **args)
        if tool == "artifact":
            return reads.artifact(self, audit, **args)
        if tool in {"cancel", "close"}:
            return self.control(tool, args["task_id"], audit)
        if tool == "respond":
            return permission_replies.respond(self, audit, **args)
        raise ToolError("unknown_tool", "Unknown tool")

    @contextmanager
    def _admission_key(self, audit, key):
        # Preserve replay-before-launch across services without holding SQLite
        # across an inventory scan or OS launch check. Bound the lock files.
        stripe = fingerprint([key.provider, key.kind, key.request_key])[:2]
        fd = _open_private(self.state.root / "locks" / f"admission-{stripe}.lock", os.O_RDWR | os.O_CREAT)
        budget = getattr(audit, "admission_budget", None) or _AdmissionBudget(time.monotonic_ns())
        try:
            while not _flock_try(fd):
                remaining = budget.remaining(_ADMISSION_WRITE_TIMEOUT)
                if not remaining or self.stopped.wait(min(remaining, 0.05)):
                    raise self._admission_timeout(audit)
            yield
        finally:
            os.close(fd)

    @contextmanager
    def _admission(self, audit, *, key=None, preflight=None):
        foreground = getattr(audit, "tool", None) in _FOREGROUND_ADMISSION
        budget = getattr(audit, "admission_budget", None)
        timeout = _ADMISSION_WRITE_TIMEOUT if foreground else None
        try:
            policy = policy_lock(self.state.root) if key is not None else nullcontext()
            key_lock = self._admission_key(audit, key) if key is not None else nullcontext()
            with audit.measure("sql"), key_lock, policy:
                if preflight is not None:
                    with self.state.read() as snapshot:
                        if admissions.replay(snapshot, key) is not None:
                            yield snapshot
                            return
                    snapshot = load_policy_snapshot(self.state.root)
                    audit.scheduling = scheduling_caller(audit) if snapshot.document.concurrency is not None else None
                    self._settle_inactive_capacity(key.provider, audit.scheduling, snapshot)
                    with self.state.read() as snapshot:
                        if budget is not None and not budget.remaining(_ADMISSION_WRITE_TIMEOUT):
                            raise self._admission_timeout(audit)
                        preflight(snapshot)
                if budget is not None:
                    # A caller that expires before this event cannot admit later.
                    budget.writer_reached.set()
                    timeout = budget.remaining(_ADMISSION_WRITE_TIMEOUT)
                    if not timeout:
                        raise self._admission_timeout(audit)
                with self.state.write(timeout=timeout) as db:
                    if budget is not None and not budget.remaining(_ADMISSION_WRITE_TIMEOUT):
                        raise self._admission_timeout(audit)
                    if self.stopped.is_set():
                        raise ToolError("audit_unavailable", "Service stopped before action admission")
                    yield db
        except (OSError, sqlite3.Error) as exc:
            if foreground and write_busy(exc):
                raise self._admission_timeout(audit, busy=exc) from exc
            audit.record_error("admission", "audit_unavailable", str(exc))
            raise ToolError("audit_unavailable", "Could not commit admission and its audit") from exc

    @staticmethod
    def _admission_timeout(audit, *, busy=None):
        reason = "state_write_busy" if busy is not None else "admission_wait_timeout"
        message = "The state database is busy." if busy is not None else "Action admission exceeded its wait budget."
        retry = ("Check that the original operation is still current, then retry cancel on the same task."
                 if audit.tool == "cancel" else "Retry with the original request key and inputs.")
        audit.record_error("admission", "audit_unavailable", str(busy) if busy is not None else message)
        return ToolError("audit_unavailable", f"{message} This call sent no native input. {retry}", reason=reason)

    def _await_action(self, future, audit):
        budget = getattr(audit, "admission_budget", None)
        if budget is not None and not wait_futures((future,), timeout=budget.remaining(_ADMISSION_WRITE_TIMEOUT)).done:
            if not budget.writer_reached.is_set():
                raise self._admission_timeout(audit)
            if audit.tool in {"steer", "cancel"} and not wait_futures(
                (future,), timeout=budget.remaining(_CONTROL_RECEIPT_TIMEOUT),
            ).done:
                raise ToolError("delivery_unknown", "Delivery is unconfirmed. Read actions for the original operation.",
                                may_have_sent=True, reason="action_receipt_pending", invocation_id=audit.invocation_id)
        return future.result()

    def _replay(self, db, key, audit):
        if record := admissions.replay(db, key):
            ref = record.operation
            operation = operation_row(db, ref.operation_id, ref.provider)
            task = task_row(db, ref.task_id)
            return reads.receipt(self, db, task, operation, True, audit)

    def admitted_reply(self, audit):
        with self.state.read() as db:
            call = db.execute("""
                SELECT provider,task_id,operation_id FROM call_audit
                WHERE invocation_id=? AND json_extract(output_json,'$.admitted')=1
            """, (audit.invocation_id,)).fetchone()
            if call is None or not call["operation_id"]:
                return None
            operation = operation_row(db, call["operation_id"], call["provider"])
            if operation is None:
                return None
            task = task_row(db, call["task_id"])
            reply = {**reads.receipt(self, db, task, operation, True, audit), "replayed": False}
        if operation["kind"] == "dispatch":
            self._add_workspace_hint(reply, task["workspace"])
        return reply

    def _add_workspace_hint(self, reply, workspace):
        # This advisory read is outside the admission transaction. Its
        # failure cannot change the durable acceptance receipt.
        try:
            with self.state.read() as db:
                neighbors = reads.workspace_in_flight(db, workspace, reply["operation_id"])
        except Exception:
            return
        if neighbors:
            reply["workspace_in_flight"] = neighbors

    def _evidence(self, ref, *, source=None, **binding):
        return {
            "binding": {"state_root_id": self.state.state_root_id, "provider": ref.provider, "task_id": ref.task_id,
                        "operation_id": ref.operation_id, **binding},
            "observed_at": utc_now(), "source_ref": source,
        }

    @staticmethod
    def _local_close(db, task):
        return db.execute("SELECT * FROM v026_task_close WHERE provider=? AND task_id=?",
                          (task["provider"], task["task_id"])).fetchone()

    @staticmethod
    def _check_open(db, task, *, page=None):
        close = TaskService._local_close(db, task) if page is None else page.closes.get((task["provider"], task["task_id"]))
        if close is not None:
            raise ToolError("recovery_unavailable", "The original task is closed",
                            task_id=task["task_id"], reason="task_closed", task_closed=True,
                            native_close=close["native_state"], operation_id=close["operation_id"])

    def _check_native_program(self, task, route):
        provider = task["provider"]
        binary = os.path.expanduser(self.settings.get(f"{provider}_binary") or provider)
        path = resolve_program(binary, cwd=task["workspace"] if provider == "codex" else None)
        if reason := PROBE_REASONS.get(path_failure(path)):
            raise ToolError("provider_unavailable", "The original provider program is unavailable.", reason=reason)
        observations = self.settings.get("agent_observations")
        native = observations.get(route) if observations is not None and path == route.path else None
        if provider == "agy" and (lookup := self.settings.get("agy_catalog_lookup")) and path == route.path:
            menu, _ = lookup(route)
            native = self.settings["agy_catalog_merge"](native, menu)
        if native is not None and native.auth == "auth_required":
            raise ToolError("provider_unavailable", "The original provider requires authentication.", reason="auth_required")

    def _check_native_access(self, db, task, *, operation=None, check_selection=True, check_program=True,
                             closing_action=None, read_access=None):
        """Check whether this route can attach to the saved session without probing it."""
        provider, task_id = task["provider"], task["task_id"]
        try:
            page = read_access.page if read_access is not None else None
            if closing_action is None:
                self._check_open(db, task, page=page)
            else:
                close = self._local_close(db, task)
                action = by_action(db, closing_action, provider)
                if (close is None or close["native_state"] != "pending" or action is None
                        or action["kind"] != "close" or action["task_id"] != task_id
                        or action["operation_id"] != operation
                        or json.loads(action["target_json"])["owner_epoch"] != task["owner_epoch"]):
                    raise ToolError("binding_mismatch", "Native close is no longer bound to its local barrier",
                                    reason="task_closed")
            route = self.settings.get("agent_routes", {}).get(provider)
            if route is None:
                raise ToolError("provider_unavailable", "The provider is not configured on this route.",
                                reason="provider_not_configured")
            if check_program:
                if read_access is None:
                    self._check_native_program(task, route)
                else:
                    read_access.check_program(self, task, route)

            if read_access is None:
                policy = load_policy_snapshot(self.state.root).document
                binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
            else:
                policy, binding = read_access.policy(self, load_policy_snapshot)
            original_route = None
            task_json = json.loads if page is None else page.load_json
            saved = task_json(task["startup_json"])
            if provider == "codex":
                permissions = saved.get("permissions") or {}
                mode = f"{permissions.get('sandbox','native')}/{permissions.get('approval_policy','native')}"
            else:
                mode = saved.get({"kimi": "kimi_permission_mode", "dsh": "dsh_permission_policy",
                                  "agy": "agy_permission_mode"}[provider])
            op = operation or task["current_operation_id"]
            if page is None:
                original = db.execute("""
                    SELECT s.route_id,s.selection_json,(
                        SELECT route_id FROM v026_operation AS first
                        WHERE first.provider=s.provider AND first.task_id=s.task_id ORDER BY rowid LIMIT 1
                    ) AS origin_route_id
                    FROM v026_operation s WHERE (s.provider,s.task_id,s.operation_id)=(?,?,?)
                """, (provider, task_id, op)).fetchone()
            else:
                original = page.selections.get((provider, task_id, op))
            if original is not None:
                original_route = original["origin_route_id"]
                if original["selection_json"] is not None:
                    saved = task_json(original["selection_json"]).get("settings", {}).get("resolved", saved)
            if provider == "codex" and "permissions.sandbox" in saved and "permissions.approval_policy" in saved:
                mode = f"{saved['permissions.sandbox']}/{saved['permissions.approval_policy']}"
            elif provider != "codex":
                mode = saved.get("permissions.mode", mode)
            operation_route = original["route_id"] if original is not None else None
            if page is None:
                check_saved_selection(policy, provider, binding, saved, mode, origin_route_id=original_route,
                                      operation_route_id=operation_route, check_selection=check_selection)
            else:
                key = (provider, task["startup_json"], original["selection_json"] if original is not None else None,
                       original_route, operation_route, check_selection)
                read_access.check_selection(key, check_saved_selection, policy, provider, binding, saved, mode,
                                            origin_route_id=original_route, operation_route_id=operation_route,
                                            check_selection=check_selection)
        except ToolError as exc:
            exc.details.setdefault("provider", provider)
            exc.details.setdefault("task_id", task_id)
            exc.native_access_blocked = True
            raise

    @contextmanager
    def native_action(self, owner, operation, *, closing_action=None):
        # The task lock spans the controller's lifetime. Local close on a live
        # owner is serialized by its worker, including work serviced inside ACP
        # RPC waits. Hold the policy lock only through launch or first byte.
        with policy_lock(self.state.root):
            owner.guard.verify()
            with self.state.read() as db:
                task = owner._owned(db)
                self._check_native_access(db, task, operation=operation, check_program=False,
                                          closing_action=closing_action)
            yield

    def history_limitation(self, db, task, *, operation=None, read_access=None):
        try:
            self._check_native_access(db, task, operation=operation, read_access=read_access)
        except ToolError as exc:
            return exc.details.get("reason", exc.code)
        return None

    def _settle_local(self, task, *, reason, audit=None, owner=None):
        """Use the original task guard to commit local closure or capacity evidence."""
        task_id = task["task_id"]
        guard = owner.guard if owner is not None else self._try_task_lock(task)
        if guard is None:
            if audit is None:
                return
            with self.state.read() as db:
                current = task_row(db, task_id)
                if reply := self._saved_control_reply(db, current, "close", current["current_operation_id"], None, audit):
                    return reply
            raise ToolError("owner_conflict", "Another process holds the original task lock.",
                            task_id=task_id, reason="original_task_lock_held")
        try:
            guard.verify()
            with self.state.read() as db:
                current = task_row(db, task_id)
                if audit is None and not self.history_limitation(db, current):
                    return
                writers = unavailable_writer_exits(db, current) if owner is None else {}
            recheck = False
            with self.state.write() as db:
                current = owner._owned(db) if owner is not None else task_row(db, task_id)
                op = current["current_operation_id"]
                if audit is not None:
                    closed = self._local_close(db, current)
                    ref = OperationRef(current["provider"], task_id, op)
                    if closed is None:
                        evidence = {**self._evidence(ref), "reason": reason}
                        state_observations.record_close(db, ref, "unconfirmed", evidence)
                        state_observations.revoke_task_notifications(db, ref)
                        turn = turn_row(db, op, current["provider"])
                        audit.admit(db, **reads.identity(current, operation_row(db, op, current["provider"]), turn))
                settling = audit is not None or self.history_limitation(db, current)
                if settling:
                    settle_unavailable_operations(db, self.state, current, writers, abandoned=owner is None,
                                                  reason="task_closed" if audit is not None else reason)
                    if audit is None:
                        # An unavailable task still needs a local exit recheck
                        # when the first census of a bound writer is inconclusive.
                        held = admissions.held_operations(db, current)
                        recheck = any(op in writers and writers[op][2] is not ProcessExit.EXITED for op in held)
                reply = None
                if audit is not None:
                    reply = self._control_reply(db, task_row(db, task_id), op, None, closed is not None, audit)
                    reply["this_call_may_have_sent"] = False
            if settling and owner is not None:
                owner.pause.reset()
            self.changed()
            self.usage_wake.set()
            return PROCESS_EXIT_UNVERIFIED if recheck else reply
        finally:
            if owner is None:
                guard.close()

    def _settle_inactive_capacity(self, provider, caller, snapshot):
        # Before rejecting new admission, check whether a stranded, unavailable
        # task has independently verifiable release evidence.
        with self.state.read() as db:
            capacity = admissions.blocked_capacity(db, root=self.state.root, policy=snapshot.document,
                                                  provider=provider, caller=caller, revision=snapshot.revision)
            if capacity is None or not capacity.owners:
                return
            candidates = {}
            for owner in capacity.owners:
                task_id = owner.operation.task_id
                if task_id in candidates:
                    continue
                task = task_row(db, task_id)
                if reason := self.history_limitation(db, task):
                    candidates[task_id] = task, reason
        # Local startup recovery may already hold the original task lock.
        # Let its settlement finish before the admission reads capacity again.
        for task, reason in candidates.values():
            with self._capacity_settlement:
                try:
                    self._settle_local(task, reason=reason)
                except ToolError as exc:
                    if exc.details.get("reason") != "task_lock_identity_unavailable":
                        raise

    def _load_policy(self):
        snapshot = load_policy_snapshot(self.state.root)
        return snapshot.document, snapshot.revision

    def _prepare_selection(self, db, provider, *, model, reasoning_effort, permissions=None, progress=None,
                           task=None, workspace=None, caller=None, preflight=False):
        document, revision = self._load_policy()
        if provider not in self.settings.get("agent_routes", {}):
            raise ToolError("provider_unavailable", "The provider is not configured on this route.",
                            provider=provider, reason="provider_not_configured")
        if preflight and (blocked := admissions.blocked_capacity(
            db, root=self.state.root, policy=document, provider=provider, caller=caller, revision=revision,
        )):
            raise capacity_error(blocked)
        startup = json.loads(task["startup_json"]) if task is not None else {}
        if task is not None:
            progress = startup.get("progress_interval_seconds")
        binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
        saved, original_route, confirmed = None, None, {}
        if task is not None:
            ref = OperationRef(provider, task["task_id"], task["current_operation_id"])
            confirmed = state_observations.confirmed_settings(db, ref) or {}
            original = db.execute("""
                SELECT route_id,selection_json FROM v026_operation WHERE provider=? AND task_id=?
                ORDER BY rowid LIMIT 1
            """, (provider, task["task_id"])).fetchone()
            if original is not None:
                original_route = original["route_id"]
                if original["selection_json"]:
                    previous = json.loads(original["selection_json"])["settings"]["resolved"]
                    if provider == "codex":
                        saved = f"{previous.get('permissions.sandbox','native')}/{previous.get('permissions.approval_policy','native')}"
                    else:
                        saved = previous.get("permissions.mode")
            if saved is None and provider == "codex":
                previous = startup.get("permissions") or {}
                saved = f"{previous.get('sandbox','native')}/{previous.get('approval_policy','native')}"
            elif saved is None:
                saved = startup.get({"kimi": "kimi_permission_mode", "dsh": "dsh_permission_policy",
                                     "agy": "agy_permission_mode"}[provider])
        catalog = self.settings.get("agent_observations")
        route = self.settings.get("agent_routes", {}).get(provider)
        observation = catalog.get(route) if catalog is not None and route is not None else None
        if provider == "agy" and route is not None and (lookup := self.settings.get("agy_catalog_lookup")):
            # Admission only reads the published probe results while holding a database transaction.
            menu, cli = lookup(route)
            observation = self.settings["agy_catalog_merge"](observation, menu)
            if observation is not None and observation.auth == "auth_required":
                raise ToolError("provider_unavailable", "The original provider requires authentication.",
                                provider=provider, reason="auth_required")
            requested = model if model is not None else getattr(document.defaults.get(provider), "model", None)
            if (cli is not None and requested is not None
                    and any(item["combination_id"] == requested for item in cli["items"])
                    and (observation is None or observation.alias(requested) is None)):
                raise ToolError("model_combination_unavailable", "The agy combination ID has no verified ACP mapping.",
                                provider=provider, reason="agy_acp_combination_unverified",
                                read={"tool": "info", "arguments": {"section": "agents", "provider": provider}})
        lookup = self.settings.get("codex_catalog_lookup")
        if provider == "codex" and route is not None and lookup is not None:
            workspace = task["workspace"] if task is not None else workspace
            observation = lookup(route, workspace=workspace)
            if observation is not None:
                from chancery.agents.catalog import observation_stale
                if observation_stale(observation):
                    observation = None
        selection = resolve_selection(
            document, provider, binding=binding, permission_request=permissions, saved_permission=saved,
            original_route_id=original_route, model=model, reasoning_effort=reasoning_effort, confirmed=confirmed,
            observation=observation,
            progress_interval_seconds=progress, followup=task is not None,
        )
        if provider == "codex" and "service_tier" in selection["settings"]["resolved"]:
            from .codex_controller import CodexController

            if "settings_plan" not in signature(CodexController.begin).parameters:
                raise ToolError("policy_unavailable", "The native controller cannot apply the selected service tier.",
                                provider=provider, reason="service_tier_native_unavailable")
        return selection, revision, document

    def _reserve(self, db, key, operation, audit, prepared, label):
        selection, revision, policy = prepared
        limit = policy.max_active if policy is not None else None
        provider = operation["provider"]
        ref = OperationRef(provider, operation["task_id"], operation["operation_id"])
        prompt = prompt_action(db, ref.operation_id, provider)
        admissions.reserve(db, key, AdmissionRecord(
            ref, prompt["action_id"], revision, self.settings.get("route_id") or "default",
            audit.caller.family, operation["accepted_at"], label, selection,
        ), limit=limit, policy=policy, root=self.state.root, caller=audit.scheduling)
        return prompt["action_id"]

    def dispatch(self, audit, provider, workspace, instruction, request_key, context="", model=None, constraints="",
                 reasoning_effort=None, permissions=None, label=None, progress_interval_seconds=None,
                 nested_delegation=None):
        audit.caller.check_delegation(provider)
        key, normalized, options = _dispatch_key(provider, workspace, instruction, request_key, context, model,
                                                 constraints, reasoning_effort, permissions, label,
                                                 progress_interval_seconds, nested_delegation)
        with self.state.read() as db:
            if reply := self._replay(db, key, audit):
                return reply
        try:
            path = Path(normalized).resolve(strict=True)
            usable = path.is_dir()
        except (OSError, RuntimeError, ValueError):
            usable = False

        if usable and provider == "agy" and (lookup := self.settings.get("agy_catalog_lookup")):
            route = self.settings.get("agent_routes", {}).get(provider)
            policy = load_policy_snapshot(self.state.root).document
            default_model = getattr(policy.defaults.get(provider), "model", None)
            if route is not None and (model is not None or default_model is not None):
                # Only the CLI menu may be refreshed here. It has its own lock
                # and deadline, and runs before opening the admission transaction.
                binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
                resolve_permissions(policy, provider, binding, permissions)
                check_provider_delegation(policy, provider)
                lookup(route, query=True)

        def prepare(db, *, preflight=False):
            if not usable:
                raise ToolError("invalid_params", "Workspace does not exist or is not a directory",
                                field="workspace", reason="workspace_not_found_or_not_directory")
            return self._prepare_selection(db, provider, model=model, reasoning_effort=reasoning_effort,
                                           permissions=permissions, progress=progress_interval_seconds,
                                           workspace=str(path), caller=audit.scheduling, preflight=preflight)

        def preflight(db):
            prepare(db, preflight=True)
            self._check_program(provider, str(path), audit)

        guard = None
        task_id = new_id()
        try:
            with self._admission(audit, key=key, preflight=preflight) as db:
                if reply := self._replay(db, key, audit):
                    return reply
                prepared = prepare(db)
                plan = prepared[0]["settings"]["resolved"]
                saved = {"model": plan.get("model", model)}
                if provider == "kimi":
                    saved["kimi_permission_mode"] = plan.get("permissions.mode", self.settings.get("kimi_permission_mode") or "yolo")
                    if "reasoning_effort" in plan:
                        saved["reasoning_effort"] = plan["reasoning_effort"]
                elif provider == "dsh":
                    saved.update(reasoning_effort=plan.get("reasoning_effort", reasoning_effort),
                                 dsh_permission_policy=plan.get("permissions.mode", self.settings.get("dsh_permission_policy") or "auto-approve"))
                else:
                    saved = {k: plan[k] for k in ("model", "reasoning_effort") if k in plan}
                saved.update(options)
                if provider == "codex":
                    if nested_delegation is not None:
                        saved["nested_delegation"] = nested_delegation
                    native = {key: plan[f"permissions.{key}"] for key in ("sandbox", "approval_policy")
                              if plan.get(f"permissions.{key}", "native") != "native"}
                    if native:
                        saved["permissions"] = native
                elif provider == "agy":
                    saved["agy_permission_mode"] = plan.get("permissions.mode", "native")
                if prepared[0]["progress_interval_seconds"] is not None:
                    saved["progress_interval_seconds"] = prepared[0]["progress_interval_seconds"]
                facts = {"session_creation": "not_started", "process_started": False,
                         "resources_released": True, "transport_open": False}
                values = (task_id, provider, str(path), str(path), dumps(saved), utc_now(), self.instance_id, dumps(facts))
                if provider == "codex":
                    db.execute("INSERT INTO codex_task(task_id,provider,workspace,project_key,startup_json,created_at,"
                               "owner_epoch,owner_id,head_json,legacy_seq) "
                               "VALUES(?,?,?,?,?,?,1,?,?,(SELECT coalesce(max(seq),0) FROM task))", values)
                else:
                    db.execute("INSERT INTO task(task_id,provider,workspace,project_key,startup_json,created_at,"
                               "owner_epoch,owner_id,head_json) VALUES (?,?,?,?,?,?,1,?,?)", values)
                task = task_row(db, task_id)
                bind_task(db, audit, task_id)
                text = instruction if provider == "codex" else compose_prompt(provider, instruction, context, constraints)
                operation = new_operation(db, task, (provider, key.kind, request_key, key.fingerprint), text, audit,
                                          context=context, audit_admission=False)
                action_id = self._reserve(db, key, operation, audit, prepared, label)
                guard = self.state.create_task_lock(task_id)
                claim = task_claims.reserve(self.state.root, task_id, guard.identity, owner_id=self.instance_id)
                if claim is None:
                    raise StateError("New task claim is already held")
                guard.attach_claim(claim)
                facts.update(lock_identity=guard.identity, owner_claim_id=guard.claim_id)
                table = "codex_task" if provider == "codex" else "task"
                db.execute(f"UPDATE {table} SET head_json=? WHERE task_id=?", (dumps(facts), task_id))
                audit.admit(db, provider=provider, task_id=task_id, operation_id=operation["operation_id"],
                            action_id=action_id)
                reply = reads.receipt(self, db, task, operation, False)
            try:
                with self._registry:
                    ctrl = self._new_controller(provider, task_id, guard, epoch=1)
                    self._set_execution_slots(ctrl, prepared[2])
                    self._start_controller(ctrl, lambda: self._begin(ctrl, operation, audit, prepared[0]))
            except Exception:
                self._failed_launch(operation, audit)
                raise
            guard = None
            self.changed()
            self._add_workspace_hint(reply, str(path))
            return reply
        finally:
            if guard is not None:
                guard.close()

    def followup(self, audit, task_id, instruction, request_key, model=None, reasoning_effort=None):
        with self.state.read() as db:
            task = task_row(db, task_id)
            audit.bind(provider=task["provider"], task_id=task_id)
            provider = task["provider"]
            audit.caller.check_delegation(provider, task_id=task_id)
            key = _followup_key(provider, task_id, instruction, request_key, model, reasoning_effort)
            if reply := self._replay(db, key, audit):
                return reply
            self._check_open(db, task)
            self._recoverable_session(db, task)
            self._check_native_access(db, task, check_selection=task["active_operation_id"] is not None)
            if task["provider"] == "codex":
                diagnostic = json.loads(task["head_json"]).get("permission_mismatch")
                if diagnostic:
                    raise ToolError("permission_mismatch", "The original task reported different permissions",
                                    task_id=task_id, permission_diagnostic=diagnostic)
        with audit.measure("lock"):
            try:
                ctrl = self._claim(task_id, for_followup=True)
            except ToolError as exc:
                if exc.code not in {"owner_conflict", "recovery_unavailable"} or exc.may_have_sent:
                    raise
                with self.state.read() as db:
                    if reply := self._replay(db, key, audit):
                        return reply
                    self._check_open(db, task_row(db, task_id))
                raise

        def admit(ctrl):
            codex = task["provider"] == "codex"
            def prepare(db, current, *, preflight=False):
                self._followup_ready(db, current, ctrl)
                try:
                    return self._prepare_selection(db, provider, model=model, reasoning_effort=reasoning_effort,
                                                   task=current, caller=audit.scheduling, preflight=preflight)
                except ToolError as exc:
                    raise with_operation(exc, current["current_operation_id"]) from exc

            def preflight(db):
                current = ctrl._owned(db)
                prepare(db, current, preflight=True)
                if ctrl.needs_native_launch():
                    try:
                        self._check_program(provider, current["workspace"], audit)
                    except ToolError as exc:
                        raise with_operation(exc, current["current_operation_id"]) from exc

            try:
                if not codex:
                    ctrl._service_received_prefix()
                    if ctrl.eof or ctrl.unusable:
                        raise ControllerRetired(task_id)
                with self._admission(audit, key=key, preflight=preflight) as db:
                    current = ctrl._owned(db)
                    if reply := self._replay(db, key, audit):
                        return reply
                    prepared = prepare(db, current)
                    operation = new_operation(db, current, (provider, key.kind, request_key, key.fingerprint),
                                              instruction, audit, audit_admission=False)
                    try:
                        action_id = self._reserve(db, key, operation, audit, prepared,
                                                  json.loads(current["startup_json"]).get("label"))
                    except ToolError as exc:
                        raise with_operation(exc, current["current_operation_id"]) from exc
                    if ctrl.guard.claim_id is not None:
                        update_task_head(db, task_id, owner_claim_id=ctrl.guard.claim_id)
                    audit.admit(db, provider=provider, task_id=task_id, operation_id=operation["operation_id"],
                                action_id=action_id)
                    reply = reads.receipt(self, db, current, operation, False)
                def start_followup():
                    self._set_execution_slots(ctrl, prepared[2])
                    return self._begin(ctrl, operation, audit, prepared[0])

                ctrl.post(start_followup)
                self.changed()
                return reply
            finally:
                if codex:
                    # Enqueue read-only work after the admission decision and any
                    # already-admitted begin have taken their places.
                    ctrl.schedule_takeover_observation()

        def read_reply():
            with self.state.read() as db:
                return self._replay(db, key, audit)

        try:
            return self._with_controller(ctrl, admit, for_followup=True, read_reply=read_reply, audit=audit)
        except ToolError as exc:
            if not exc.may_have_sent and exc.code in {"owner_conflict", "recovery_unavailable"}:
                if reply := read_reply():
                    return reply
            raise

    def _check_program(self, provider, workspace, audit):
        if not self.steering_available:
            return
        from chancery.agents import PROBE_REASONS, read_inventory, route_rows
        from chancery.agents.probe import check_launch

        routes = self.settings["agent_routes"]
        programs = self.settings["agent_programs"]
        observations = self.settings.get("agent_observations")
        if provider not in routes:
            raise ToolError("provider_unavailable", "This state schema does not support the provider.",
                            provider=provider, reason="state_schema_requires_migration")
        binary = os.path.expanduser(self.settings.get(f"{provider}_binary") or provider)
        path = resolve_program(binary, cwd=workspace if provider == "codex" else None)
        route = replace(routes[provider], path=path)
        startup = programs.get(provider)
        inventory = read_inventory(self.state)
        program, prior_reason = None, None
        if inventory is not None:
            _, _, program, prior_reason = next(
                route_rows(inventory, {provider: route}, audit.caller.family, programs, observations),
            )

        started, failure = check_launch(route, binary, workspace)
        outdated = (route.path != routes[provider].path or prior_reason in PROBE_REASONS.values()
                    or startup is not None and (route.path != startup["path"] or startup["probe"] in PROBE_REASONS))
        if failure or (started and outdated):
            # Supply current connection evidence. The installation check does
            # not read output, so it contributes no version value.
            routes[provider] = route
            programs[provider] = {"path": route.path, "version": None, "probe": failure or "version_failed",
                                  "source": "service_start", "observed_at": utc_now()}
        reason = PROBE_REASONS.get(failure)
        if not reason and program:
            auth = program["auth"]
            if auth["status"] in {"logged_out", "auth_required"} and not auth["expired"]:
                reason = auth["status"]
        if not reason and observations is not None:
            native = observations.get(route)
            if native is not None and native.auth == "auth_required":
                reason = "auth_required"
        if reason:
            raise ToolError("provider_unavailable", "The service's native provider is unavailable",
                            provider=provider, reason=reason)

    def _check_steer_permissions(self, db, task, operation_id):
        check_permission_mismatch(task)
        task_id = task["task_id"]
        decision = db.execute("""
            SELECT route_id, selection_json,
                (SELECT route_id FROM v026_operation WHERE provider='codex' AND task_id=?
                 ORDER BY rowid LIMIT 1) AS original_route
            FROM v026_operation WHERE provider='codex' AND task_id=? AND operation_id=?
        """, (task_id, task_id, operation_id)).fetchone()
        if decision is not None and decision["selection_json"] is not None:
            settings = json.loads(decision["selection_json"])["settings"]["resolved"]
            selected = {name: settings[f"permissions.{name}"] for name in ("sandbox", "approval_policy")}
        else:
            selected = json.loads(task["startup_json"]).get("permissions", {})
        pair = f"{selected.get('sandbox', 'native')}/{selected.get('approval_policy', 'native')}"
        document, _ = self._load_policy()
        binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
        origin = decision["original_route"] if decision is not None else None
        admitted_route = decision["route_id"] if decision is not None else None
        allowed, fallback = allowed_permissions(document, "codex", binding, original_route_id=origin,
                                                operation_route_id=admitted_route)
        if pair not in allowed:
            raise permission_refusal(
                "codex", pair, allowed, permission_default(document.permissions["codex"], allowed, fallback),
                saved=True, task_id=task_id, operation_id=operation_id,
                message="The original Codex turn's permissions are outside the current approved range.",
            )

    def steer(self, audit, task_id, instruction, request_key):
        input_sha = fingerprint({"task_id": task_id, "instruction": instruction})
        with self.state.read() as db:
            task = task_row(db, task_id)
            provider = task["provider"]
            audit.bind(provider=provider, task_id=task_id)
            if provider != "codex":
                raise ToolError("unsupported_provider", "Only Codex supports insertion into an active turn",
                                provider=provider, task_id=task_id)
            audit.caller.check_delegation(provider, task_id=task_id)
            if not self.steering_available:
                raise ToolError("steer_storage_unavailable", "The Codex steering state extension is unavailable",
                                task_id=task_id)
            from . import codex_steering

            reads.schedule_steering_repair(self, db, task)
            original = codex_steering.lookup(db, request_key, input_sha)
            if original is None:
                # A bound live writer can steer even if its launcher was removed.
                self._check_native_access(db, task, check_program=False)
                op = task["current_operation_id"]
                self._check_steer_permissions(db, task, op)
                turn = turn_row(db, op, provider)
                if turn is None or turn["terminal_kind"] is None:
                    self._check_recovery(task, operation_id=op)
            else:
                return self._replay_steer(db, audit, original)
        ctrl = self.controller(task_id)
        if (turn is None or turn["native_turn_id"] is None or turn["terminal_kind"] is not None
                or task["active_operation_id"] != turn["operation_id"] or ctrl is None
                or ctrl.eof or ctrl.stopping or ctrl.read_only or ctrl.connection != turn["connection_id"]):
            raise codex_steering.not_active(task_id, turn, operation_id=op)
        try:
            return self._await_action(ctrl.post(lambda: ctrl.steer(audit, request_key, input_sha, instruction, op)), audit)
        except ControllerRetired:
            with self.state.read() as db:
                if original := codex_steering.lookup(db, request_key, input_sha):
                    return self._replay_steer(db, audit, original)
                task = task_row(db, task_id)
                turn = turn_row(db, op, provider)
                if task["current_operation_id"] == op and (turn is None or turn["terminal_kind"] is None):
                    self._check_recovery(task, operation_id=op)
                raise codex_steering.not_active(task_id, turn, operation_id=op)
        except ToolError as exc:
            raise with_operation(exc, op) from exc

    def _replay_steer(self, db, audit, original):
        from . import codex_steering

        task_id, turn_id = original["task_id"], original["turn_id"]
        audit.bind(operation_id=original["operation_id"], turn_id=turn_id)
        if codex_steering.pending_turns(db, task_id, turn_id):
            self.schedule_recovery(task_id, codex_turn_id=turn_id)
        return codex_steering.receipt(codex_steering.receipt_view(db, original), True)

    @staticmethod
    def _recoverable_session(db, task):
        op = task["current_operation_id"]
        outcome = json.loads(operation_row(db, op, task["provider"])["outcome_json"])
        code = (outcome.get("diagnostic") or {}).get("code")
        if outcome["state"] == "failed" and code == NATIVE_RECOVERY_UNAVAILABLE:
            turn = turn_row(db, op, task["provider"])
            raise ToolError("recovery_unavailable", "The original native session could not be recovered",
                            task_id=task["task_id"], operation_id=op, turn_id=turn["turn_id"] if turn is not None else None,
                            reason=code)
        return outcome

    @staticmethod
    def _followup_ready(db, task, ctrl):
        TaskService._check_open(db, task)
        outcome = TaskService._recoverable_session(db, task)
        task_id, op = task["task_id"], task["current_operation_id"]
        turn = turn_row(db, op, task["provider"])
        fields = {"task_id": task_id, "operation_id": op, "turn_id": turn["turn_id"] if turn is not None else None}
        if turn is not None and original_process(turn, ctrl.epoch)[1] is ProcessExit.ALIVE:
            raise ToolError("recovery_unavailable", "The original native process is still alive",
                            **fields, reason=PROCESS_ALIVE)
        if task["provider"] == "codex":
            if task["active_operation_id"] is not None:
                raise ToolError("operation_unsettled", "Original Codex operation is still active", **fields)
            if (turn is not None and turn["terminal_kind"] is not None) or prompt_action(db, op, "codex")["phase"] == "not_sent":
                return
            raise ToolError("recovery_unavailable", "The original Codex send or turn outcome is unresolved", **fields)
        facts = json.loads(task["head_json"])
        phase = prompt_action(db, op)["phase"]
        if ctrl.integrity_error or facts.get("integrity_error"):
            raise ToolError("recovery_unavailable", "Original native journal failed integrity checks", **fields)
        if task["active_operation_id"] is not None:
            raise ToolError("operation_unsettled", "Original operation is still active", **fields)
        if pending_interaction(db, turn, include_conflict=True):
            raise ToolError("operation_unsettled", "Original operation still has a pending native request", **fields)
        if facts.get("native_session_closed"):
            raise ToolError("recovery_unavailable", "Original native session is closed", **fields)
        close = close_action(db, facts)
        if close is not None:
            receipt = delivery(close)["native_receipt"] or {}
            if close["phase"] in PENDING_CONTROL or not receipt.get("native_rejected_without_effect"):
                raise ToolError("operation_unsettled", "Original session has a close action", **fields)
        if turn is not None and turn["terminal_kind"] is not None:
            return
        if recovered := outcome.get("recovered_session"):
            original = attachments(db, task_id, bound=True)
            if (turn is not None and original is not None and recovered.get("native_record_ref")
                    and turn["session_key"] == recovered["session_key"] == original["session_key"]
                    and recovered["native_session_id"] == original["native_session_id"]):
                return
        if phase == "not_sent":
            if ctrl.session is not None and not ctrl.eof and not ctrl.unusable:
                return
            # A cold controller can verify and resume the saved ACP session even
            # when the latest, unsent operation has no turn of its own.
            original = attachments(db, task_id, bound=True)
            if original is not None and original["native_session_id"]:
                return
            end = (outcome.get("observation_end_basis") or {}).get("local_end", {})
            pre_init_cancel = task["provider"] == "dsh" and end.get("reason") == "cancel_before_send"
            if (end.get("reason") == "initialization_failed" or pre_init_cancel) and (
                facts.get("session_creation") in {"not_started", "not_created"} and facts.get("resources_released")
            ):
                return
        code = (outcome.get("diagnostic") or {}).get("code")
        limitation = {"reason": code} if code == NATIVE_RECOVERY_UNAVAILABLE else {}
        raise ToolError("recovery_unavailable", "Original send or prompt outcome is unresolved", **fields, **limitation)

    def status(self, audit, task_id, since_revision=None):
        head = reads.read_status(self, task_id, audit)
        if since_revision == head["revision"]:
            return {"unchanged": True, "revision": since_revision}
        return head

    def wait(self, audit, task_id=None, tasks=None, seconds=25, since_revision=None):
        deadline = self.clock()+seconds
        if task_id is not None:
            return self._wait_one(audit, task_id, seconds, since_revision, deadline)
        bound, observations = {}, {}
        heads = reads.WaitHeads()
        refs = list({dumps(ref, sort_keys=True): ref for ref in tasks}.values())
        while True:
            version = self._change_version()
            at = self.clock()
            final = at >= deadline or self.stopped.is_set()
            read_deadline = at + _FINAL_WAIT_READ_SECONDS if final else deadline
            with audit.measure("sql"):
                groups = reads.mixed_snapshot(self, refs, bound, observations, read_deadline,
                                              wait_heads=heads, final=final)
            evaluated = bool(groups["completed"] or groups["needs_interaction"] or any(
                item.get("observation_ended") or item.get("reason") in {"binding_mismatch", "task_not_found"}
                for item in groups["unknown"]
            ) or any(reads.callback_diagnostic(item) for group in ("in_flight", "unknown") for item in groups[group]))
            stopped = self.stopped.is_set()
            if not final and not evaluated and (stopped or self.clock() >= deadline):
                # A peer may have committed after this snapshot was opened.
                continue
            if stopped:
                return {**groups, "wait_timed_out": False, "observation_stopped": True}
            if evaluated or final:
                return {**groups, "wait_timed_out": not evaluated}
            with audit.measure("poll"):
                self._await_change(version, deadline-self.clock())

    def _wait_one(self, audit, task_id, seconds, since_revision, deadline):
        initial = None
        heads = reads.WaitHeads()
        while True:
            version = self._change_version()
            final = not seconds or self.clock() >= deadline or self.stopped.is_set()
            with audit.measure("sql"):
                head = reads.read_status(self, task_id, audit, wait_heads=heads, final=final)
            revision = head["revision"]
            pending = reads.ready_requests(head)
            settled = head["prompt_terminal"] or head.get("observation_end_basis") or head["native_session_closed"]
            progress = head["provider"] == "dsh" and head["answer_characters"] and (
                initial is None or head["answer_characters"] != initial["answer_characters"]
            )
            changed = since_revision is not None and revision != since_revision and head["state"] != "unknown"
            unavailable = "native_access" in head and not head["attached"]
            ready = bool(settled or unavailable or pending or progress or changed or reads.callback_diagnostic(head))
            if since_revision == revision:
                ready = False
            stopped = self.stopped.is_set()
            if not final and not ready and (stopped or self.clock() >= deadline):
                continue
            if ready or stopped or final:
                if since_revision == revision:
                    head = {"unchanged": True, "revision": revision}
                else:
                    head.update(reads.wait_guidance(head, pending))
                return {**head, "wait_timed_out": not (ready or stopped),
                        **({"observation_stopped": True} if stopped else {})}
            initial = initial or head
            with audit.measure("poll"):
                self._await_change(version, deadline-self.clock())

    def control(self, kind, task_id, audit):
        with self.state.read() as db:
            task = task_row(db, task_id)
            provider = task["provider"]
            reads.schedule_steering_repair(self, db, task)
            op = task["current_operation_id"]
            turn = turn_row(db, op, provider)
            fields = reads.identity(task, operation_row(db, op, provider), turn)
            audit.bind(**fields)
            if reply := self._saved_control_reply(db, task, kind, op, turn, audit):
                return reply
            limitation = self.history_limitation(db, task)
            exit_verified = json.loads(operation_row(db, op, provider)["outcome_json"]).get("writer_exit_evidence")

        if kind == "close" and (limitation or exit_verified):
            reason = limitation or exit_verified["reason"]
            ctrl = self.controller(task_id)
            if ctrl is not None and not ctrl.stopping:
                try:
                    return self._await_action(
                        ctrl.post(lambda: self._settle_local(task, reason=reason, audit=audit, owner=ctrl)), audit,
                    )
                except ControllerRetired:
                    ctrl.thread.join(2)
            with self._capacity_settlement:
                return self._settle_local(task, reason=reason, audit=audit)
        if limitation:
            try:
                with self.state.read() as db:
                    self._check_native_access(db, task_row(db, task_id))
            except ToolError as exc:
                raise with_operation(exc, op) from exc

        def read_reply():
            with self.state.read() as db:
                current = task_row(db, task_id)
                return self._saved_control_reply(db, current, kind, op, turn_row(db, op, provider), audit)

        def run(owner):
            if kind == "cancel" and (reply := self._cancel_original_process(owner, op, audit)) is not None:
                return reply
            if provider != "codex":
                return self._control(owner, kind, op, audit)
            if kind == "cancel":
                return owner.cancel(op, audit)
            with self.state.write() as db:
                current = owner._owned(db)
                if current["current_operation_id"] != op:
                    raise ToolError("operation_unsettled", "The task advanced before close", **fields)
                already_closed = self._local_close(db, current)
                ref = OperationRef(provider, task_id, op)
                state_observations.record_close(db, ref, "unconfirmed", self._evidence(ref))
                state_observations.revoke_task_notifications(db, ref)
                settle_unavailable_operations(db, self.state, current, {}, abandoned=False, reason="task_closed")
                reply = self._control_reply(db, task_row(db, task_id), op, None, bool(already_closed), audit)
            owner.pause.reset()
            return reply

        try:
            with audit.measure("lock"):
                ctrl = self._claim(task_id)
            return self._with_controller(ctrl, run, read_reply=read_reply, audit=audit)
        except ToolError as exc:
            if not exc.may_have_sent and exc.code in {"owner_conflict", "recovery_unavailable"}:
                if reply := read_reply():
                    return reply
            raise with_operation(exc, op) from exc
        except PersistenceFailed as exc:
            with self.state.read() as db:
                current = task_row(db, task_id)
                action = self._control_action(db, current, kind, op)
                if action is not None and self.known_write(action) is not None:
                    return self._control_reply(db, current, op, action, False, audit)
            raise ToolError("audit_unavailable", "Could not persist the action before native delivery", **fields) from exc

    def _cancel_original_process(self, owner, op, audit):
        scope = f"cancel:{op}"
        with self.state.read() as db:
            task = owner._owned(db)
            provider = task["provider"]
            turn = turn_row(db, op, provider)
            if task["current_operation_id"] != op or turn is None or turn["terminal_kind"] is not None:
                return None
            identity, status = original_process(turn, owner.epoch)
            if status is ProcessExit.UNKNOWN:
                action = by_scope(db, scope, provider)
                if action is not None and action["phase"] not in {"intent", "not_sent"}:
                    previous_epoch = json.loads(action["target_json"]).get("owner_epoch")
                    if type(previous_epoch) is int and previous_epoch < owner.epoch:
                        raise ToolError("recovery_unavailable", "The previous cancel has no verified native stop",
                                        task_id=owner.task_id, operation_id=op, turn_id=turn["turn_id"],
                                        action_id=action["action_id"], reason=PROCESS_EXIT_UNVERIFIED)
                return None
        if status is ProcessExit.EXITED:
            with self.state.write() as db:
                task = owner._owned(db)
                turn = turn_row(db, op, provider)
                settled = record_process_exit(db, self.state, task, turn, identity)
                reply = self._saved_control_reply(db, task, "cancel", op, turn_row(db, op, provider), audit)
            if settled:
                owner.pause.reset()
                if provider != "codex":
                    self.usage_wake.set()
                self.changed()
            return reply

        with self._admission(audit) as db:
            task = owner._owned(db)
            turn = turn_row(db, op, provider)
            if task["current_operation_id"] != op or turn is None or turn["terminal_kind"] is not None:
                return self._saved_control_reply(db, task, "cancel", op, turn, audit)
            action = by_scope(db, scope, provider)
            target = {"method": "stop_original_process", "pid": identity["pid"], "process_birth": identity["birth"],
                      "owner_epoch": owner.epoch}
            if action is None:
                action = add_action(db, task, op, turn["turn_id"], "cancel", scope, target, audit)
            else:
                table = "codex_action" if provider == "codex" else "action"
                target["invocation_id"] = audit.invocation_id
                receipt = json.loads(action["receipt_json"] or "{}")
                if action["attempt_no"]:
                    receipt["target"] = json.loads(action["target_json"])
                action = db.execute(
                    f"UPDATE {table} SET target_json=?,receipt_json=?,turn_id=? WHERE action_id=? RETURNING *",
                    (dumps(target), dumps(receipt), turn["turn_id"], action["action_id"]),
                ).fetchone()
            action = transition_action(db, action, "attempting", provider=provider)
            clear_pause(db, provider, owner.task_id, "cancel", operation_id=op)
            audit.admit(db, provider=provider, task_id=owner.task_id, operation_id=op, turn_id=turn["turn_id"],
                        action_id=action["action_id"])
        owner.pause.reset()
        refusal = None
        try:
            with audit.measure("native_write"), self.native_action(owner, op):
                status, sent = stop_owned_process(identity)
        except ToolError as exc:
            if not getattr(exc, "native_access_blocked", False):
                raise
            refusal, sent = exc, False
        with owner._storage_write() as db:
            task = owner._owned(db)
            turn = turn_row(db, op, provider)
            terminal = status is ProcessExit.EXITED and record_process_exit(db, self.state, task, turn, identity)
            if not terminal and turn["terminal_kind"] is None:
                retain_capacity(db, task, op, identity, status)
            phase = "confirmed" if sent and terminal else "sent" if sent else "not_sent"
            receipt = {"kind": "original_native_process_exit"} if terminal else None
            write = {"write_status": "written" if sent else "not_written"}
            if refusal is not None:
                write["write_error"] = {"origin": refusal.details.get("reason", refusal.code), "message": str(refusal)}
            action = transition_action(db, action, phase, provider=provider, receipt=receipt, **write)
            reply = self._control_reply(db, task_row(db, owner.task_id), op, action, False, audit)
        if terminal and provider != "codex":
            self.usage_wake.set()
        self.changed()
        return reply

    def _saved_control_reply(self, db, task, kind, op, turn, audit):
        if kind == "cancel":
            # The saved native terminal is sufficient even if the old writer
            # still holds the lock. Always use the operation selected on entry.
            action = self._control_action(db, task, kind, op)
            if turn is not None and turn["terminal_kind"] is not None:
                return self._control_reply(db, task, op, action, action is not None, audit)
            ctrl = self.controller(task["task_id"])
            if (action is not None and action["phase"] in {"sent", "confirmed", "unknown"}
                    and ctrl is not None and not ctrl.stopping and not ctrl.eof
                    and json.loads(action["target_json"]).get("owner_epoch") == task["owner_epoch"] == ctrl.epoch):
                return self._control_reply(db, task, op, action, True, audit)
        if kind == "close" and self._local_close(db, task):
            op = task["current_operation_id"]
            action = self._control_action(db, task, kind, op) if task["provider"] != "codex" else None
            return self._control_reply(db, task, op, action, True, audit)

    @staticmethod
    def _control_action(db, task, kind, op):
        if kind == "cancel":
            return by_scope(db, f"cancel:{op}", task["provider"])
        candidate = close_action(db, json.loads(task["head_json"]))
        return candidate if candidate is not None and (
            action_binding(candidate)[0] == op or task["current_operation_id"] == op
        ) else None

    def _control(self, ctrl, kind, op, audit):
        ctrl._service_received_prefix()
        task_id = ctrl.task_id
        with self._admission(audit) as db:
            task = ctrl._owned(db)
            turn = turn_row(db, op)
            facts = json.loads(task["head_json"])
            outcome = json.loads(operation_row(db, op)["outcome_json"])
            terminal = turn is not None and bool(turn["terminal_kind"])
            action = self._control_action(db, task, kind, op)
            if kind == "close" and self._local_close(db, task):
                return self._control_reply(db, task, op, action, True, audit)
            if task["current_operation_id"] != op or (
                kind == "cancel" and (
                    terminal or outcome.get("observation_end_basis")
                    or facts.get("native_session_closed") and operation_close(db, facts, op) is not None
                )
            ):
                return self._control_reply(db, task, op, action, action is not None, audit)
            receipt = delivery(action)["native_receipt"] if action is not None else None
            retry = action is not None and (
                action["phase"] == "not_sent" or (receipt or {}).get("native_rejected_without_effect")
            )
            if action is not None and (not retry or facts.get("native_session_closed")):
                return self._control_reply(db, task, op, action, True, audit)
            if action is not None and kind == "close" and json.loads(action["target_json"])["owner_epoch"] != ctrl.epoch:
                action = None
            if ctrl.integrity_error or facts.get("integrity_error"):
                raise ToolError("recovery_unavailable", "Original native journal failed integrity checks", task_id=task_id)
            if kind == "close" and not ctrl.initializing and ctrl.transport is None and not (
                attachments(db, task_id, bound=True) is not None
            ) and task["active_operation_id"] is None:
                if action is not None:
                    return self._control_reply(db, task, op, action, True, audit)
                ref = OperationRef(task["provider"], task_id, op)
                state_observations.record_close(db, ref, "unconfirmed", self._evidence(ref))
                state_observations.revoke_task_notifications(db, ref)
                settle_unavailable_operations(db, self.state, task, {}, abandoned=False, reason="task_closed")
                return self._control_reply(db, task_row(db, task_id), op, None, False, audit)
            turn_id = turn["turn_id"] if turn is not None else None
            if action is None:
                scope = f"cancel:{op}" if kind == "cancel" else f"close:{ctrl.session_key or task_id}:{ctrl.epoch}"
                action = add_action(db, task, op, turn_id, kind, scope, {"owner_epoch": ctrl.epoch}, audit)
            audit.admit(db, provider=task["provider"], task_id=task_id, operation_id=op, turn_id=turn_id,
                        action_id=action["action_id"])
            if kind == "close":
                action = arm_close(db, action, op, turn_id)
                update_task_head(db, task_id, close_action_id=action["action_id"])
                ref = OperationRef(task["provider"], task_id, op)
                state_observations.record_close(db, ref, "pending", self._evidence(ref, source=action["action_id"]))
                state_observations.revoke_task_notifications(db, ref)
            prompt = prompt_action(db, op)
            intercept = (prompt["phase"] == "intent" and ctrl.session is None
                         and facts.get("session_creation") in {"not_started", "not_created"})
            if kind == "close":
                settle_unavailable_operations(db, self.state, task, {}, abandoned=False, reason="session_close_before_send")
            elif prompt["phase"] == "intent":
                transition_action(db, prompt, "not_sent", write_status="not_written")
            if kind == "cancel":
                clear_pause(db, task["provider"], task_id, "cancel", operation_id=op)
                prompt_delivery = reads.observed_delivery(self, prompt)
                bound = (turn is not None and ctrl.session is not None
                         and turn["connection_id"] == ctrl.connection and turn["session_key"] == ctrl.session_key
                         and prompt_delivery["write_status"] == "written")
                if not bound:
                    action = transition_action(db, action, "not_sent", write_status="not_written")
                else:
                    action = ctrl._attempt_action(db, action, turn_id, None)
                if bound or prompt["phase"] == "intent":
                    set_outcome(db, op, state="stopping")
            if intercept:
                reason = "cancel_before_send" if kind == "cancel" else "session_close_before_send"
                finish_observation(db, op, "interrupted", reason)
        ctrl.pause.reset()
        self.changed()
        if intercept:
            ctrl.intercept_startup = True
            self.usage_wake.set()
        if kind == "close":
            ctrl.close_intent = action["action_id"]
            ctrl.close_audit = audit
            if ctrl.session and not ctrl.initializing:
                ctrl.drive_close(action["action_id"], audit)
            else:
                ctrl.post(lambda: self._drive_close(ctrl, op, action["action_id"], audit))
        elif action["phase"] == "attempting":
            ctrl.send_cancel(action, audit)
        with self.state.read() as db:
            return self._control_reply(db, task_row(db, task_id), op, by_action(db, action["action_id"]), False, audit)

    def _drive_close(self, ctrl, op, action_id, audit):
        if ctrl.initializing:
            return
        if ctrl.transport is None and ctrl._prompt_phase(op) != "not_sent":
            ctrl.initializing = op
            try:
                ctrl._connect(op, configure=False, closing_action=action_id)
            except NativeError as exc:
                ctrl.unusable = True
                with self.state.write() as db:
                    ctrl._owned(db)
                    transition_action(db, by_action(db, action_id), "not_sent", write_status="not_written",
                                      write_error={"origin": exc.origin, "message": str(exc), "raw_error": exc.raw_error})
                self.changed()
                return
            finally:
                ctrl.initializing = None
        ctrl.drive_close(action_id, audit)

    def _control_reply(self, db, task, op, action, replayed, audit):
        reply = reads.operation_head(self, db, task, operation_row(db, op, task["provider"]))
        audit.bind(**reply, action_id=action["action_id"] if action is not None else None)
        if action is None:
            return {**reply, "action_id": None, "delivery": None, "replayed": replayed}
        reply.update(action_id=action["action_id"], delivery=reads.observed_delivery(
            self, action, recovering=reply.get("recovery") is not None,
        ), replayed=replayed)
        if errors := audit.errors(op):
            reply["audit_errors"] = errors
        return reply
