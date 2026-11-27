"""Task admission, control and bounded observations across providers."""

from contextlib import contextmanager
from dataclasses import replace
import json
import os
from pathlib import Path
from queue import SimpleQueue
import sqlite3
from threading import Condition, Event, Lock, Thread
import time

from chancery.api.caller_sessions import bind_task
from chancery.codex_permissions import check_allowed, check_task_permissions
from chancery.common import ToolError, dumps, fingerprint, utc_now
from chancery.native import NativeError, compose_prompt
from chancery.permissions import respond as permission_replies
from chancery.state import StateError
from . import reads
from .controller import Controller, ControllerRetired, PersistenceFailed
from .records import (
    PENDING_CONTROL, action_binding, add_action, arm_close, attachments, by_action, by_scope, close_action,
    delivery, finish_observation, has_steer_storage, keyed_operation, new_id, new_operation, operation_close, operation_row,
    pending_codex_answers, pending_interaction, prompt_action, set_outcome, task_row, transition_action, turn_row,
    unconfirmed_codex_turns, update_task_head,
)


class TaskService:
    def __init__(self, state, settings, *, clock=time.monotonic):
        self.state, self.settings, self.clock = state, settings, clock
        self.instance_id = new_id()
        self.stopped = Event()
        self.usage_wake = Event()
        self._changed = Condition()
        self._version = 0
        self._controllers = {}
        self._registry = Lock()
        self._recoveries = SimpleQueue()
        self._pending_recoveries = set()
        self._writes_without_receipt = {}
        self.codex_observations = None
        try:
            self._recover_on_start()
            if self.steering_available:
                if not settings.get("agent_routes"):
                    from chancery.agents.routes import resolve_routes

                    settings["agent_routes"] = resolve_routes(settings)
                settings.setdefault("agent_programs", {})
        except BaseException:
            self.stop_observing()
            raise
        self._recovery_worker = Thread(target=self._recover_orphans, name="chancery-recovery", daemon=True)
        self._recovery_worker.start()

    def concurrency(self):
        with self._registry:
            return {"owned_tasks": len(self._controllers)}

    def sample_native(self, now):
        with self._registry:
            controllers = tuple(self._controllers.values())
        for controller in controllers:
            controller.sample_native(now)

    def controller(self, task_id):
        with self._registry:
            return self._controllers.get(task_id)

    def released(self, controller):
        with self._registry:
            controller.guard.close()
            if self._controllers.get(controller.task_id) is controller:
                del self._controllers[controller.task_id]
        self.changed()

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
                                   min(0.05, max(0, remaining)))

    def stop_observing(self):
        self.stopped.set()
        if self.codex_observations is not None:
            self.codex_observations.stop()
        self.changed()

    def close(self):
        self.stop_observing()
        self._recoveries.put(None)
        with self._registry:
            controllers = list(self._controllers.values())
        for ctrl in controllers:
            ctrl.stop()
        deadline = self.clock() + 3
        for ctrl in controllers:
            ctrl.join_after_stop(max(0, deadline-self.clock()))
        self._recovery_worker.join(max(0, deadline-self.clock()))
        if self.codex_observations is not None:
            self.codex_observations.join(max(0, deadline-self.clock()))

    def schedule_recovery(self, task_id, *, codex_turn_id=None):
        with self._registry:
            if self.stopped.is_set() or task_id in self._pending_recoveries:
                return
            if ctrl := self._controllers.get(task_id):
                if codex_turn_id is not None:
                    from .codex_controller import CodexController

                    if isinstance(ctrl, CodexController):
                        ctrl.schedule_observation(codex_turn_id)
                return
            self._pending_recoveries.add(task_id)
            self._recoveries.put(task_id)

    def _recover_on_start(self):
        with self.state.read() as db:
            self.steering_available = has_steer_storage(db)
            saved_steers = self.steering_available and db.execute("SELECT 1 FROM v025_steer LIMIT 1").fetchone() is not None
            repair_steers = False
            if saved_steers:
                from . import codex_steering

                repair_steers = (codex_steering.legacy_rejections(db).fetchone() is not None
                                 or codex_steering.turns_with_unprojected_conflicts(db).fetchone() is not None)
        if repair_steers:
            from .codex_projection import repair_saved_steer_answers

            with self.state.write() as db:
                codex_steering.repair_legacy_rejections(db)
                repair_saved_steer_answers(db)
        with self.state.read() as db:
            stale = dict.fromkeys(row["task_id"] for row in db.execute("""
                SELECT task_id FROM task WHERE owner_id IS NOT NULL
                UNION ALL SELECT task_id FROM codex_task WHERE owner_id IS NOT NULL OR active_operation_id IS NOT NULL
                """))
            stale.update(dict.fromkeys(turn["task_id"] for turn in pending_codex_answers(db)))
            stale.update(dict.fromkeys(turn["task_id"] for turn in unconfirmed_codex_turns(db)))
            if saved_steers:
                stale.update(dict.fromkeys(turn["task_id"] for turn in codex_steering.pending_turns(db)))
        for task_id in stale:
            try:
                ctrl = self._claim(task_id)
                ctrl.recovery.result()
            except ToolError as exc:
                if exc.code not in {"owner_conflict", "recovery_unavailable"}:
                    raise

    def _recover_orphans(self):
        try:
            while not self.stopped.is_set():
                task_id = self._recoveries.get()
                if task_id is None:
                    return
                try:
                    self._claim(task_id)
                except (ToolError, OSError):
                    pass
                finally:
                    with self._registry:
                        self._pending_recoveries.discard(task_id)
        except (OSError, sqlite3.Error, RuntimeError):
            return

    def _claim(self, task_id, *, for_followup=False):
        if self.stopped.is_set():
            raise ToolError("recovery_unavailable", "Service is stopping", task_id=task_id)
        with self._registry:
            if ctrl := self._controllers.get(task_id):
                return ctrl
            with self.state.read() as db:
                task = task_row(db, task_id)
                identity = json.loads(task["head_json"]).get("lock_identity")
            try:
                guard = self.state.try_task_lock(task_id, identity)
            except (StateError, OSError) as exc:
                raise ToolError("recovery_unavailable", "Original task lock cannot be verified",
                                task_id=task_id, reason="task_lock_identity_unavailable") from exc
            if guard is None:
                raise ToolError("owner_conflict", "Another process owns the original task", task_id=task_id)
            try:
                ctrl = self._new_controller(task["provider"], task_id, guard, epoch=None,
                                            defer_takeover_observation=for_followup)
            except BaseException:
                guard.close()
                raise
            ctrl.recovery = self._start_controller(ctrl, ctrl.takeover)
            return ctrl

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
        return CodexController(self, task_id, guard, epoch=epoch,
                               defer_takeover_observation=defer_takeover_observation)

    def _start_controller(self, ctrl, first):
        self._controllers[ctrl.task_id] = ctrl
        return ctrl.start(first)

    def _with_controller(self, ctrl, run, *, for_followup=False):
        try:
            return ctrl.post(lambda: run(ctrl)).result()
        except ControllerRetired:
            ctrl.thread.join(2)
            if ctrl.thread.is_alive() or self.stopped.is_set():
                raise
            new = self._claim(ctrl.task_id, for_followup=for_followup)
            return new.post(lambda: run(new)).result()

    def call(self, tool, args, audit):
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
    def _admission(self, audit):
        try:
            with audit.measure("sql"), self.state.write() as db:
                if self.stopped.is_set():
                    raise ToolError("audit_unavailable", "Service stopped before action admission")
                yield db
        except (OSError, sqlite3.Error) as exc:
            audit.record_error("admission", "audit_unavailable", str(exc))
            raise ToolError("audit_unavailable", "Could not commit admission and its audit") from exc

    def _replay(self, db, key, audit):
        if operation := keyed_operation(db, *key):
            task = task_row(db, operation["task_id"])
            return reads.receipt(self, db, task, operation, True, audit)

    def dispatch(self, audit, provider, workspace, instruction, request_key, context="", model=None, constraints="",
                 reasoning_effort=None, permissions=None, label=None, progress_interval_seconds=None):
        audit.caller.check_delegation(provider)
        options = {key: value for key, value in (
            ("label", label), ("progress_interval_seconds", progress_interval_seconds),
        ) if value is not None}
        selected = {key: value for key, value in (permissions or {}).items() if value != "native"}
        if selected:
            options["permissions"] = selected
        normalized = os.path.normpath(os.path.abspath(os.path.expanduser(workspace)))
        key_data = {"workspace": normalized, "instruction": instruction, "context": context, "model": model, **options}
        if provider in {"dsh", "codex"}:
            key_data["reasoning_effort"] = reasoning_effort
        if provider == "dsh":
            key_data["constraints"] = constraints
        key = provider, "dispatch", request_key, fingerprint(key_data)
        with self.state.read() as db:
            if reply := self._replay(db, key, audit):
                return reply
        try:
            path = Path(normalized).resolve(strict=True)
            usable = path.is_dir()
        except (OSError, RuntimeError, ValueError):
            usable = False
        guard = None
        task_id = new_id()
        try:
            with self._admission(audit) as db:
                if reply := self._replay(db, key, audit):
                    return reply
                if selected:
                    check_allowed(self.settings, selected)
                if not usable:
                    raise ToolError("invalid_params", "Workspace does not exist or is not a directory",
                                    field="workspace", reason="workspace_not_found_or_not_directory")
                self._check_program(provider, str(path), audit)
                guard = self.state.create_task_lock(task_id)
                saved = {"model": model}
                if provider == "kimi":
                    saved["kimi_permission_mode"] = self.settings.get("kimi_permission_mode") or "yolo"
                elif provider == "dsh":
                    saved.update(reasoning_effort=reasoning_effort,
                                 dsh_permission_policy=self.settings.get("dsh_permission_policy") or "auto-approve")
                else:
                    saved = {k: v for k, v in {"model": model, "reasoning_effort": reasoning_effort}.items() if v is not None}
                saved.update(options)
                facts = {"lock_identity": guard.identity, "session_creation": "not_started", "process_started": False,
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
                operation = new_operation(db, task, key, text, audit, context=context)
                reply = reads.receipt(self, db, task, operation, False)
            with self._registry:
                ctrl = self._new_controller(provider, task_id, guard, epoch=1)
                self._start_controller(ctrl, lambda: ctrl.begin(operation["operation_id"], audit))
            guard = None
            self.changed()
            return reply
        finally:
            if guard is not None:
                guard.close()

    def followup(self, audit, task_id, instruction, request_key):
        input_sha = fingerprint({"task_id": task_id, "instruction": instruction})
        with self.state.read() as db:
            task = task_row(db, task_id)
            audit.bind(provider=task["provider"], task_id=task_id)
            audit.caller.check_delegation(task["provider"], task_id=task_id)
            key = task["provider"], "followup", request_key, input_sha
            if reply := self._replay(db, key, audit):
                return reply
            if task["provider"] == "codex":
                check_task_permissions(self.settings, task)
        with audit.measure("lock"):
            try:
                ctrl = self._claim(task_id, for_followup=True)
            except ToolError as exc:
                if exc.code != "owner_conflict":
                    raise
                with self.state.read() as db:
                    if reply := self._replay(db, key, audit):
                        return reply
                raise

        def admit(ctrl):
            codex = task["provider"] == "codex"
            try:
                if not codex:
                    ctrl._service_received_prefix()
                    if ctrl.eof or ctrl.unusable:
                        raise ControllerRetired(task_id)
                with self._admission(audit) as db:
                    current = ctrl._owned(db)
                    if reply := self._replay(db, key, audit):
                        return reply
                    if codex:
                        check_task_permissions(self.settings, current)
                    self._followup_ready(db, current, ctrl)
                    if ctrl.needs_native_launch():
                        self._check_program(current["provider"], current["workspace"], audit)
                    operation = new_operation(db, current, key, instruction, audit)
                    reply = reads.receipt(self, db, current, operation, False)
                ctrl.post(lambda: ctrl.begin(operation["operation_id"], audit))
                self.changed()
                return reply
            finally:
                if codex:
                    # Enqueue read-only work after the admission decision and any
                    # already-admitted begin have taken their places.
                    ctrl.schedule_takeover_observation()

        return self._with_controller(ctrl, admit, for_followup=True)

    def _check_program(self, provider, workspace, audit):
        if not self.steering_available:
            return
        from chancery.agents import PROBE_REASONS, read_inventory, route_rows
        from chancery.agents.probe import check_launch
        from chancery.agents.routes import resolve_program

        routes = self.settings["agent_routes"]
        programs = self.settings["agent_programs"]
        binary = os.path.expanduser(self.settings.get(f"{provider}_binary") or provider)
        route = replace(routes[provider], path=resolve_program(binary))
        startup = programs.get(provider)
        inventory = read_inventory(self.state)
        program, prior_reason = None, None
        if inventory is not None:
            _, _, program, prior_reason = next(route_rows(inventory, {provider: route}, audit.caller.family, programs))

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
            if auth["status"] == "logged_out" and not auth["expired"]:
                reason = "logged_out"
        if reason:
            raise ToolError("provider_unavailable", "The service's native provider is unavailable",
                            provider=provider, reason=reason)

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

            original = codex_steering.lookup(db, request_key, input_sha)
            if original is None:
                check_task_permissions(self.settings, task)
                turn = turn_row(db, task["current_operation_id"], provider)
            else:
                return self._replay_steer(db, audit, original)
        ctrl = self.controller(task_id)
        if (turn is None or turn["native_turn_id"] is None or turn["terminal_kind"] is not None
                or task["active_operation_id"] != turn["operation_id"] or ctrl is None
                or ctrl.eof or ctrl.stopping or ctrl.read_only or ctrl.connection != turn["connection_id"]):
            raise codex_steering.not_active(task_id, turn)
        try:
            return ctrl.post(lambda: ctrl.steer(audit, request_key, input_sha, instruction)).result()
        except ControllerRetired:
            with self.state.read() as db:
                if original := codex_steering.lookup(db, request_key, input_sha):
                    return self._replay_steer(db, audit, original)
                task = task_row(db, task_id)
                raise codex_steering.not_active(task_id, turn_row(db, task["current_operation_id"], provider))

    def _replay_steer(self, db, audit, original):
        from . import codex_steering

        task_id, turn_id = original["task_id"], original["turn_id"]
        audit.bind(operation_id=original["operation_id"], turn_id=turn_id)
        if codex_steering.pending_turns(db, task_id, turn_id):
            self.schedule_recovery(task_id, codex_turn_id=turn_id)
        return codex_steering.receipt(original, True)

    @staticmethod
    def _followup_ready(db, task, ctrl):
        task_id, op = task["task_id"], task["current_operation_id"]
        if task["provider"] == "codex":
            turn = turn_row(db, op, "codex")
            if task["active_operation_id"] is not None:
                raise ToolError("operation_unsettled", "Original Codex operation is still active", task_id=task_id, operation_id=op)
            if (turn is not None and turn["terminal_kind"] is not None) or prompt_action(db, op, "codex")["phase"] == "not_sent":
                return
            raise ToolError("recovery_unavailable", "The original Codex send or turn outcome is unresolved",
                            task_id=task_id, operation_id=op, turn_id=turn["turn_id"] if turn is not None else None)
        facts = json.loads(task["head_json"])
        outcome = json.loads(operation_row(db, op)["outcome_json"])
        turn = turn_row(db, op)
        phase = prompt_action(db, op)["phase"]
        if ctrl.integrity_error or facts.get("integrity_error"):
            raise ToolError("recovery_unavailable", "Original native journal failed integrity checks", task_id=task_id)
        if task["active_operation_id"] is not None:
            raise ToolError("operation_unsettled", "Original operation is still active", task_id=task_id)
        if pending_interaction(db, turn, include_conflict=True):
            raise ToolError("operation_unsettled", "Original operation still has a pending native request", task_id=task_id)
        if facts.get("native_session_closed"):
            raise ToolError("recovery_unavailable", "Original native session is closed", task_id=task_id)
        close = close_action(db, facts)
        if close is not None:
            receipt = delivery(close)["native_receipt"] or {}
            if close["phase"] in PENDING_CONTROL or not receipt.get("native_rejected_without_effect"):
                raise ToolError("operation_unsettled", "Original session has a close action", task_id=task_id)
        if turn is not None and turn["terminal_kind"] is not None:
            return
        if phase == "not_sent":
            if ctrl.session is not None and not ctrl.eof and not ctrl.unusable:
                return
            end = (outcome.get("observation_end_basis") or {}).get("local_end", {})
            pre_init_cancel = task["provider"] == "dsh" and end.get("reason") == "cancel_before_send"
            if (end.get("reason") == "initialization_failed" or pre_init_cancel) and (
                facts.get("session_creation") in {"not_started", "not_created"} and facts.get("resources_released")
            ):
                return
        raise ToolError("recovery_unavailable", "Original send or prompt outcome is unresolved", task_id=task_id,
                        operation_id=op, turn_id=turn["turn_id"] if turn is not None else None)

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
        refs = list({dumps(ref, sort_keys=True): ref for ref in tasks}.values())
        while True:
            version = self._change_version()
            with audit.measure("sql"):
                groups = reads.mixed_snapshot(self, refs, bound, observations, deadline if seconds else None)
            evaluated = bool(groups["completed"] or groups["needs_interaction"] or any(
                item.get("observation_ended") or item.get("reason") in {"binding_mismatch", "task_not_found"}
                for item in groups["unknown"]
            ) or any(reads.callback_diagnostic(item) for group in ("in_flight", "unknown") for item in groups[group]))
            if self.stopped.is_set():
                return {**groups, "wait_timed_out": False, "observation_stopped": True}
            if evaluated or self.clock() >= deadline:
                return {**groups, "wait_timed_out": not evaluated}
            with audit.measure("poll"):
                self._await_change(version, deadline-self.clock())
            if self.clock() >= deadline and not self.stopped.is_set():
                return {**groups, "wait_timed_out": True}

    def _wait_one(self, audit, task_id, seconds, since_revision, deadline):
        initial = None
        while True:
            version = self._change_version()
            with audit.measure("sql"):
                head = reads.read_status(self, task_id, audit)
            revision = head["revision"]
            pending = reads.ready_requests(head)
            settled = head["prompt_terminal"] or head.get("observation_end_basis") or head["native_session_closed"]
            progress = head["provider"] == "dsh" and head["answer_characters"] and (
                initial is None or head["answer_characters"] != initial["answer_characters"]
            )
            changed = since_revision is not None and revision != since_revision and head["state"] != "unknown"
            ready = bool(settled or pending or progress or changed or reads.callback_diagnostic(head))
            if since_revision == revision:
                ready = False
            stopped = self.stopped.is_set()
            if ready or stopped or self.clock() >= deadline or seconds == 0:
                if since_revision == revision:
                    head = {"unchanged": True, "revision": revision}
                return {**head, "wait_timed_out": not (ready or stopped),
                        **({"observation_stopped": True} if stopped else {})}
            initial = initial or head
            with audit.measure("poll"):
                self._await_change(version, deadline-self.clock())

    def control(self, kind, task_id, audit):
        with self.state.read() as db:
            task = task_row(db, task_id)
            provider = task["provider"]
            op = task["current_operation_id"]
            turn = turn_row(db, op, provider)
            fields = reads.identity(task, operation_row(db, op, provider), turn)
        audit.bind(**fields)
        if kind == "close" and task["provider"] != "dsh":
            raise ToolError("unsupported_provider", "Only DSH provides a native close action", **fields)
        with audit.measure("lock"):
            ctrl = self._claim(task_id)
        if provider == "codex":
            return self._with_controller(ctrl, lambda owner: owner.cancel(op, audit))
        try:
            return self._with_controller(ctrl, lambda owner: self._control(owner, kind, op, audit))
        except PersistenceFailed as exc:
            with self.state.read() as db:
                current = task_row(db, task_id)
                action = self._control_action(db, current, kind, op)
                if action is not None and self.known_write(action) is not None:
                    return self._control_reply(db, current, op, action, False, audit)
            raise ToolError("audit_unavailable", "Could not persist the action before native delivery", **fields) from exc

    @staticmethod
    def _control_action(db, task, kind, op):
        if kind == "cancel":
            return by_scope(db, f"cancel:{op}")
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
                terminal and attachments(db, task_id) is not None
            ) and task["active_operation_id"] is None:
                if action is not None:
                    return self._control_reply(db, task, op, action, True, audit)
                raise ToolError("recovery_unavailable", "Original native session is unavailable for close", task_id=task_id)
            turn_id = turn["turn_id"] if turn is not None else None
            if action is None:
                scope = f"cancel:{op}" if kind == "cancel" else f"close:{ctrl.session_key or task_id}:{ctrl.epoch}"
                action = add_action(db, task, op, turn_id, kind, scope, {"owner_epoch": ctrl.epoch}, audit)
            audit.admit(db, provider=task["provider"], task_id=task_id, operation_id=op, turn_id=turn_id,
                        action_id=action["action_id"])
            if kind == "close":
                action = arm_close(db, action, op, turn_id)
                update_task_head(db, task_id, close_action_id=action["action_id"])
            prompt = prompt_action(db, op)
            intercept = (prompt["phase"] == "intent" and ctrl.session is None
                         and facts.get("session_creation") in {"not_started", "not_created"})
            if prompt["phase"] == "intent":
                transition_action(db, prompt, "not_sent", write_status="not_written")
            if kind == "cancel":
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
                ctrl._connect(op)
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
        if action is None:
            return {**reply, "action_id": None, "delivery": None, "replayed": replayed}
        audit.bind(**reply, action_id=action["action_id"])
        reply.update(action_id=action["action_id"], delivery=reads.observed_delivery(self, action), replayed=replayed)
        if errors := audit.errors(op):
            reply["audit_errors"] = errors
        return reply
