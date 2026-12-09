"""TaskService entry points for the Mode B state generation."""

from concurrent.futures import TimeoutError
from contextlib import contextmanager
from pathlib import Path
from threading import Condition, Event, Lock
import time
from uuid import uuid4

from chancery.common import ToolError, fingerprint
from chancery.native import NativeError, compose_prompt
from chancery.policy.selection import RouteBinding, check_delegation, check_saved_selection, resolve_selection
from chancery.policy.store import load_policy_snapshot, modeb_policy_lock
from chancery.state.modeb_projection import (
    ModeBProjection, identity, native_binding, ref_for, select_operation, tool_error, turn_record, wait_complete,
)
from chancery.state.modeb_schema import load_json
from chancery.state.modeb_store import (
    AuditCall, CapacityLimits, ModeBError, ProviderLimit, ReserveRequest, read_turn_config, resolve_ref, steer_scope,
    steer_state,
)
from chancery.state.v026_scheduling import SchedulingCaller

from . import TaskService, _dispatch_key, _followup_key, reads
from .modeb_controller import ModeBController


def _permission(provider, resolved):
    if provider == "codex":
        return f"{resolved.get('permissions.sandbox', 'native')}/{resolved.get('permissions.approval_policy', 'native')}"
    return resolved.get("permissions.mode")


def _limits(policy, provider):
    concurrency = policy.concurrency
    provider_rule = concurrency.providers.get(provider) if concurrency is not None else None
    if policy.max_active == 0 or provider_rule is not None and provider_rule.max_active == 0:
        raise ToolError("capacity_reached", "Current policy has disabled new execution", provider=provider)
    return CapacityLimits(
        max_open=concurrency.max_open if concurrency is not None else None,
        max_active=policy.max_active,
        providers=tuple(ProviderLimit(name, values.max_active, values.first_session_burst)
                        for name, values in concurrency.providers.items() if values.max_active) if concurrency is not None else (),
    )


class ModeBTaskService(TaskService):
    def __init__(self, state, settings, *, clock=time.monotonic, native_sources=None):
        self.state, self.settings, self.clock = state, settings, clock
        self.instance_id = str(uuid4())
        self.stopped, self.usage_wake = Event(), Event()
        self._changed, self._registry, self._version = Condition(), Lock(), 0
        self._controllers = {}
        self.admission_store = state.admission_store
        self.steering_available = False
        self.evidence_store = None
        self.native_observer = None
        self.codex_observations = None
        self.modeb_projection = ModeBProjection(state, live=self._live, native_sources=native_sources,
                                          register_source_root=self._register_source_root)
        self._unsubscribe = state.changes.subscribe(self.changed)

    def _live(self, ref):
        controller = self.controller(ref.task_id)
        return controller.live(ref) if controller is not None else None

    def _register_source_root(self, provider, workspace, saved_home):
        from chancery.agents.routes import kimi_home
        from chancery.native.env import clean_child_env
        from chancery.usage.modeb import source_alias

        env = clean_child_env()
        if provider == "codex":
            configured = self.settings.get("codex_home") or env.get("CODEX_HOME") or Path(env["HOME"]) / ".codex"
        elif provider == "kimi":
            configured = kimi_home(workspace, env)
        elif provider == "dsh":
            configured = self.settings.get("dsh_home") or env.get("DSH_HOME") or Path(env["HOME"]) / ".dsh"
        else:
            return
        source = Path(saved_home).expanduser().resolve()
        if Path(configured).expanduser().resolve() == source:
            self.modeb_projection.sources.register(provider, source_alias(provider, saved_home), source)

    def start_recovery(self):
        # A dead owner can leave a verified Codex terminal with its answer read unfinished.
        with self.state.read() as db:
            pending = db.execute("""
                SELECT t.task_id,o.operation_id,b.turn_id,o.provider FROM capacity c
                JOIN operation o ON o.id=c.op JOIN turn b ON b.op=o.id
                JOIN task t ON (t.id,t.provider)=(o.task,o.provider)
                WHERE c.state<>'released' AND o.provider='codex' AND o.active=1 AND b.terminal_kind='completed'
            """).fetchall()
        for row in pending:
            ref = ref_for(row)
            lease = self.state.leases.try_acquire("task", ref.task_id)
            if lease is not None:
                with lease, self.state.write(task=ref) as tx:
                    tx.finish_codex_answer(ref, reason="owner_lease_unavailable")
        self.changed()

    def sample_native(self, now):
        return None

    def stop_observing(self):
        self.stopped.set()
        self.usage_wake.set()
        self.changed()

    def close(self):
        self.stop_observing()
        self._unsubscribe()
        with self._registry:
            controllers = tuple(self._controllers.values())
        for controller in controllers:
            controller.stop()
        until = time.monotonic() + 5
        for controller in controllers:
            controller.join_after_stop(max(0, until - time.monotonic()))

    def released(self, controller):
        with self._registry:
            if self._controllers.get(controller.task_id) is controller:
                del self._controllers[controller.task_id]
        self.changed()

    def call(self, tool, args, audit=None):
        try:
            if tool in ("dispatch", "followup", "status", "wait"):
                return getattr(self, tool)(audit=audit, **args)
            if tool == "tasks":
                return reads.tasks_page(self, audit=audit, **args)
            if tool == "result":
                return reads.result(self, audit, **args)
            if tool == "respond":
                return self.respond(audit=audit, **args)
            if tool in ("close", "cancel"):
                return self.control(tool, args["task_id"], audit)
            if tool == "artifact":
                return reads.artifact(self, audit, **args)
            if tool == "steer":
                return self.steer(audit=audit, **args)
        except ModeBError as exc:
            raise tool_error(exc) from exc
        except NativeError as exc:
            raise ToolError(getattr(exc, "code", "native_unavailable"), str(exc),
                            may_have_sent=exc.write_status in ("unknown", "written")) from exc
        raise ToolError("unknown_tool", "Unknown tool")

    def caller_for(self, audit):
        if audit is None:
            return None
        if isinstance(scheduling := getattr(audit, "scheduling", None), SchedulingCaller):
            return scheduling
        if isinstance(audit, AuditCall):
            family, conn = audit.identity.get("caller_family") or "unknown", audit.connection_id
        else:
            family, conn = audit.caller.family, audit.log.connection_id

        def key(granularity, value):
            return fingerprint([self.state.generation.state_root_id, family, granularity, value])

        connection_key = key("connection", conn)
        if not isinstance(audit, AuditCall) and audit.caller.source != "conflict":
            from chancery.api.caller_sessions import claude_session_id, for_call
            from chancery.hosts.codex_wait import thread_id

            session = (thread_id(audit) if family == "codex" else
                       claude_session_id(for_call(audit).session_id) if family == "claude" else None)
            if session and session != "00000000-0000-0000-0000-000000000000":
                return SchedulingCaller(family, key("session", session), "session", (connection_key,),
                                        connection_key=connection_key)
        eligible = family in ("claude", "codex", "kimi", "dsh", "agy") and (
            isinstance(audit, AuditCall) or audit.caller.source != "conflict")
        return SchedulingCaller(family, connection_key, "connection", burst_eligible=eligible,
                                connection_key=connection_key)

    @staticmethod
    def _audit(audit, ref=None):
        if audit is None or isinstance(audit, AuditCall):
            return audit
        return audit.admission_audit(ref)

    def action_audit(self, tx, audit, ref):
        if audit is not None and not isinstance(audit, AuditCall):
            audit.admit(tx, **identity(ref))
            return audit.invocation_id
        call = self._audit(audit, ref)
        if call is None:
            return None
        if call.ref is None:
            from dataclasses import replace

            call = replace(call, ref=ref, provider=ref.provider)
        tx.insert_call_audit(call)
        return call.invocation_id

    @staticmethod
    def _bind_audit(audit, ref, **fields):
        if audit is not None and not isinstance(audit, AuditCall):
            audit.bind(**identity(ref), **fields)

    @contextmanager
    def _policy(self):
        with modeb_policy_lock(self.state):
            yield load_policy_snapshot(self.state.root)

    def _route(self, provider):
        routes = self.settings.get("agent_routes")
        if routes is not None and provider not in routes:
            raise ToolError("provider_unavailable", "Provider is absent from this registration", provider=provider)
        return routes.get(provider) if routes is not None else None

    def _selection(self, policy, provider, *, model, reasoning_effort, permissions=None, previous=None, progress=None):
        prior = load_json(previous["selection"]) if previous is not None else {}
        prior_plan = prior.get("settings", {}).get("resolved", {})
        confirmed = (read_turn_config(previous["config"], previous["selection"], previous["operation_id"],
                                      previous["connection_id"]).get("effective", {}) if previous is not None else {})
        binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
        catalog, route = self.settings.get("agent_observations"), self._route(provider)
        observation = catalog.get(route) if catalog is not None and route is not None else None
        selection = resolve_selection(
            policy.document, provider, binding=binding, permission_request=permissions,
            saved_permission=_permission(provider, prior_plan) if previous is not None else None,
            original_route_id=prior.get("route_id"), model=model, reasoning_effort=reasoning_effort,
            confirmed=confirmed, observation=observation, progress_interval_seconds=progress,
            followup=previous is not None,
        )
        return {**selection, "policy_revision": policy.revision, "route_id": binding.route_id}

    def native_settings(self, provider, resolved):
        settings = dict(self.settings)
        settings.update({name: resolved.get(name) for name in ("model", "reasoning_effort")})
        if provider == "codex":
            settings["permissions"] = {name.split(".", 1)[1]: value for name, value in resolved.items()
                                       if name.startswith("permissions.") and value != "native"}
        else:
            field = "permission_policy" if provider == "dsh" else "permission_mode"
            settings[f"{provider}_{field}"] = resolved["permissions.mode"]
        return settings

    def check_effective(self, provider, selected, configuration=None):
        with self._policy() as policy:
            binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
            check_saved_selection(policy.document, provider, binding, selected, _permission(provider, selected))
            if configuration is not None:
                check_delegation(policy.document, provider, configuration.get("effective_model"),
                                 configuration.get("effective_reasoning_effort"), selected.get("service_tier"))

    def _receipt(self, reservation, audit=None):
        # Reservation and its original operation/turn are read under one snapshot.
        with self.state.read() as db:
            row = select_operation(db, reservation.ref.task_id, operation_id=reservation.ref.operation_id)
            head = self.modeb_projection.head(db, row)
        ref = ref_for(row)
        self._bind_audit(audit, ref)
        return {**reservation.receipt, **head, "replayed": reservation.replayed,
                "operation": {**identity(ref), "kind": row["kind"], "request_key": row["request_key"],
                              "acceptance": "accepted", "state": head["state"]}}

    def _new_owner(self, ref, workspace, original=None, *, audit=None, before_followup=False):
        if self.stopped.is_set():
            raise ToolError("owner_unavailable", "The Mode B service is shutting down")
        claim = self.state.leases.try_claim(ref.task_id, self.instance_id)
        if claim is None:
            raise ToolError("owner_conflict", "The original task has another live claim", task_id=ref.task_id)
        lease = None
        try:
            lease = self.state.leases.try_acquire("task", ref.task_id, claim=claim)
            if lease is None:
                raise ToolError("owner_conflict", "The original task has another live writer", task_id=ref.task_id)
            with self.state.read() as db:
                row = select_operation(db, ref.task_id)
            with self.state.write(task=ref.task_id) as tx:
                if audit is not None and before_followup:
                    # Reserving the followup will bind its invocation to a new operation.
                    if not isinstance(audit, AuditCall):
                        audit.audit_effect(tx, ref, tool="claim_owner", stage="followup_owner")
                elif audit is not None:
                    self.action_audit(tx, audit, ref)
                owner = tx.claim_owner(ref.task_id, row["owner_epoch"], lease=lease)
            controller = ModeBController(self, ref, workspace, lease, claim, owner, original=original)
            with self._registry:
                self._controllers[ref.task_id] = controller
            try:
                controller.start()
            except BaseException:
                self.released(controller)
                raise
            return controller
        except BaseException:
            try:
                if lease is not None:
                    lease.close()
            finally:
                claim.close()
            raise

    def dispatch(self, audit, provider, workspace, instruction, request_key, context="", model=None, constraints="",
                 reasoning_effort=None, permissions=None, label=None, progress_interval_seconds=None,
                 nested_delegation=None):
        if provider not in ("codex", "kimi", "dsh", "agy"):
            raise ToolError("invalid_params", "Unknown Mode B Provider", provider=provider)
        if audit is not None and not isinstance(audit, AuditCall):
            audit.caller.check_delegation(provider)
        key, normalized, _ = _dispatch_key(provider, workspace, instruction, request_key, context, model, constraints,
                                           reasoning_effort, permissions, label, progress_interval_seconds, nested_delegation)
        if replay := self.admission_store.replay(key):
            return self._receipt(replay, audit)
        try:
            path = Path(normalized).resolve(strict=True)
            usable = path.is_dir()
        except (OSError, RuntimeError, ValueError):
            usable = False
        if not usable:
            raise ToolError("invalid_params", "Workspace must be an existing directory", field="workspace")
        workspace = str(path)
        with self._policy() as policy:
            selection = self._selection(policy, provider, model=model, reasoning_effort=reasoning_effort,
                                        permissions=permissions, progress=progress_interval_seconds)
            if label is not None:
                selection["label"] = label
            receipt = {"status": "accepted", **({"label": label} if label is not None else {})}
            startup = {"label": label, "settings": {"nested_delegation": nested_delegation or "allow"}}
            reservation = self.admission_store.reserve(ReserveRequest(
                key, workspace, self.settings.get("project_key") or workspace, instruction,
                context=context, limits=_limits(policy.document, provider), caller=self.caller_for(audit),
                selection=selection, startup=startup, receipt=receipt, audit=self._audit(audit),
            ))
        if not reservation.replayed:
            controller = None
            try:
                prompt = instruction if provider == "codex" else compose_prompt(provider, instruction, context, constraints)
                controller = self._new_owner(reservation.ref, workspace)
                controller.nested_delegation = nested_delegation or "allow"
                controller.post(lambda: controller.begin(reservation.ref, prompt, context, selection, audit))
            except Exception:
                if controller is not None:
                    controller.stop()
                    controller.join_after_stop(5)
                with self.state.write(task=reservation.ref) as tx:
                    call = self.action_audit(tx, audit, reservation.ref)
                    tx.fail_unarmed_prompt(reservation.ref, "controller_start_failed", invocation_id=call)
                raise
        return self._receipt(reservation, audit)

    def followup(self, audit, task_id, instruction, request_key, model=None, reasoning_effort=None):
        with self.state.read() as db:
            current = select_operation(db, task_id)
            ref = ref_for(current)
            key = _followup_key(ref.provider, task_id, instruction, request_key, model, reasoning_effort)
            replay = self.admission_store.replay(key, task_id=task_id, db=db)
        if replay is not None:
            return self._receipt(replay, audit)
        if audit is not None and not isinstance(audit, AuditCall):
            audit.caller.check_delegation(ref.provider)
        self._ready_for_followup(current)

        def admit(controller):
            with self.state.read() as db:
                row = select_operation(db, task_id)
                if replay := self.admission_store.replay(key, task_id=task_id, db=db):
                    return replay
                self._ready_for_followup(row)
            with self._policy() as policy:
                selection = self._selection(policy, ref.provider, model=model, reasoning_effort=reasoning_effort,
                                            previous=row)
                reservation = self.admission_store.reserve(ReserveRequest(
                    key, row["workspace"], row["project_key"], instruction, task_id=task_id,
                    limits=_limits(policy.document, ref.provider), caller=self.caller_for(audit), selection=selection,
                    receipt={"status": "accepted"}, audit=self._audit(audit),
                ))
            if not reservation.replayed:
                controller.begin_after_admission(
                    lambda: controller.begin(reservation.ref, instruction, "", selection, audit))
            return reservation

        return self._receipt(self._run_on_owner(ref, current, audit, admit, before_followup=True), audit)

    def _run_on_owner(self, ref, row, audit, run, *, before_followup=False, reopen=True):
        controller = self.controller(ref.task_id)
        if controller is not None:
            try:
                job = controller.post(lambda: run(controller))
            except ToolError as exc:
                if exc.code != "owner_unavailable" or not controller.stopping.is_set():
                    raise
                controller.join_after_stop(5)
            else:
                return self._await(job)
        if not reopen:
            raise ToolError("owner_unavailable", "No live native connection can perform the requested action",
                            task_id=ref.task_id)
        with self.state.read() as db:
            original = native_binding(turn_record(db, ref))
        controller = self._new_owner(ref, row["workspace"], original, audit=audit, before_followup=before_followup)
        controller.nested_delegation = load_json(row["startup"]).get("settings", {}).get("nested_delegation", "allow")
        controller._settings = load_json(row["selection"]).get("settings", {}).get("resolved", {})
        job = None
        try:
            job = controller.post(lambda: run(controller))
            result = self._await(job)
        except Exception:
            if job is None or job.done():
                controller.stop()
                controller.join_after_stop(5)
            raise
        return result

    @staticmethod
    def _ready_for_followup(row):
        closed = load_json(row["head"]).get("closed")
        if closed and row["provider"] != "dsh":
            raise ToolError("recovery_unavailable", "The original task is closed", **identity(ref_for(row)),
                            reason="task_closed", task_closed=True, native_close="unconfirmed")
        if row["close_phase"] in ("attempting", "unknown", "sent", "confirmed") or closed:
            raise ToolError("conflict", "The task has a native close barrier", task_id=row["task_id"])
        if row["active"] or row["terminal_kind"] is None or row["turn_id"] is None:
            raise ToolError("task_not_ready", "Followup requires a verified original native terminal",
                            task_id=row["task_id"])

    @staticmethod
    def _await(future):
        try:
            return future.result(timeout=35)
        except TimeoutError as exc:
            raise ToolError("operation_timeout", "The original controller did not return a receipt", may_have_sent=True) from exc

    def status(self, audit, task_id, since_revision=None):
        head = self.modeb_projection.status(task_id)
        self._bind_audit(audit, ref_for(head))
        return {"unchanged": True, "revision": since_revision} if since_revision == head["revision"] else head

    def wait(self, audit, task_id=None, tasks=None, seconds=25, since_revision=None):
        if (task_id is None) == (tasks is None):
            raise ToolError("invalid_params", "Wait requires a task or an explicit list of original references")
        deadline = self.clock() + seconds
        pinned = {}
        while True:
            version = self._change_version()
            if task_id is not None:
                head = self.modeb_projection.status(task_id)
                self._bind_audit(audit, ref_for(head))
                ready = (wait_complete(head) or head["state"] == "unknown"
                         or any(item["respondable"] for item in head["pending_requests"])
                         or since_revision is not None and since_revision != head["revision"])
            else:
                head = self.modeb_projection.wait_snapshot(tasks, pinned)
                ready = bool(head["completed"] or head["unknown"] or head["needs_interaction"])
            remaining = deadline - self.clock()
            if self.stopped.is_set():
                return {**head, "wait_timed_out": False, "observation_stopped": True}
            if ready or remaining <= 0:
                return {**head, "wait_timed_out": not ready}
            self._await_change(version, min(remaining, 2.0))

    def admitted_reply(self, audit):
        with self.state.read() as db:
            call = self._audit(audit)
            if call is None:
                return None
            row = db.execute("""
                SELECT t.task_id,o.operation_id,t.provider FROM call_audit c
                JOIN operation o ON o.id=c.op JOIN task t ON t.id=o.task
                WHERE c.invocation_id=?
            """, (call.invocation_id,)).fetchone()
            if row is None:
                return None
            return self.modeb_projection.head(db, select_operation(db, row["task_id"], operation_id=row["operation_id"]))

    def live_request(self, db, item):
        try:
            row = select_operation(db, item["task_id"], operation_id=item["operation_id"], turn_id=item["turn_id"])
        except ToolError:
            return None, "original_revision_superseded"
        head = self.modeb_projection.head(db, row)
        request = next((req for req in head["pending_requests"] if req["respondable"] and all(
            req.get(key) == item.get(key) for key in ("request_id", "kind", "generation")
        )), None)
        return (request, None) if request is not None else (None, "original_request_not_ready")

    def respond(self, audit, task_id, request_id, **args):
        controller = self.controller(task_id)
        if controller is None:
            raise ToolError("binding_mismatch", "The original callback connection is unavailable", request_id=request_id)
        reply = self._await(controller.post(lambda: controller.respond(request_id, audit, **args)))
        self._bind_audit(audit, ref_for(reply), action_id=reply["action_id"])
        return reply

    def steer_receipt(self, db, task_id, request_key, digest, *, replayed):
        row = db.execute("""
            SELECT a.*,t.task_id,o.operation_id,b.turn_id,t.provider FROM action a
            JOIN task t ON t.id=a.task JOIN operation o ON o.id=a.op JOIN turn b ON b.op=o.id
            WHERE a.kind='steer' AND a.scope_key IN (?,?)
        """, (steer_scope(request_key), "legacy-steer:" + request_key)).fetchone()
        if row is None:
            return None
        if row["task_id"] != task_id or row["fingerprint"].hex() != digest:
            raise ToolError("request_key_conflict", "Steering key already belongs to different input")
        state = steer_state(row)
        return {**identity(ref_for(row)), "action_id": row["action_id"], "steer_id": row["action_id"],
                "request_key": request_key, "state": state, "replayed": replayed,
                "write_status": "not_written" if state == "not_written" else
                "unknown" if state == "send_unknown" else "written", "write_status_scope": "business_action"}

    def steer(self, audit, task_id, instruction, request_key):
        digest = fingerprint({"task_id": task_id, "instruction": instruction})
        with self.state.read() as db:
            row = select_operation(db, task_id)
            ref = ref_for(row)
            if ref.provider != "codex":
                self._bind_audit(audit, ref)
                raise ToolError("unsupported_provider", "Only Codex supports insertion into an active turn")
            if audit is not None and not isinstance(audit, AuditCall):
                audit.caller.check_delegation(ref.provider, task_id=task_id)
            saved = self.steer_receipt(db, task_id, request_key, digest, replayed=True)
        if saved is None:
            self._bind_audit(audit, ref)
            controller = self.controller(task_id)
            if controller is None or ref.turn_id is None or row["terminal_kind"] is not None:
                raise ToolError("turn_not_active", "No active Codex writer is verified for this turn")
            saved = self._await(controller.post(lambda: controller.steer(ref, request_key, digest, instruction, audit)))
        self._bind_audit(audit, ref_for(saved), action_id=saved["action_id"])
        return saved

    def control(self, kind, task_id, audit):
        with self.state.read() as db:
            row = select_operation(db, task_id)
            ref = ref_for(row)
            self._bind_audit(audit, ref)
            action = db.execute("""
                SELECT a.action_id,a.phase FROM action a JOIN operation o ON o.id=a.op
                WHERE o.operation_id=? AND a.kind=? ORDER BY a.id DESC LIMIT 1
            """, (ref.operation_id, kind)).fetchone()
            if action is not None:
                status = {"sent": "written", "confirmed": "written", "not_sent": "not_written"}.get(
                    action["phase"], "unknown")
                self._bind_audit(audit, ref, action_id=action["action_id"])
                confirmed = kind == "close" and action["phase"] == "confirmed"
                return {**identity(ref), "action_id": action["action_id"], "write_status": status, "replayed": True,
                        "write_status_scope": "business_action", "native_session_closed": confirmed,
                        **({"task_closed": confirmed, "native_close": "closed" if confirmed else
                            "pending" if action["phase"] in ("attempting", "sent") else "unconfirmed"}
                           if kind == "close" else {})}
            if kind == "cancel" and (not row["active"] or row["terminal_kind"] is not None):
                raise ToolError("task_not_active", "The original turn is no longer active", task_id=task_id)
        if kind == "close" and ref.provider != "dsh":
            return self._close_local(task_id, audit)
        reopen = kind == "close" and ref.turn_id is not None and not row["active"]
        reply = self._run_on_owner(ref, row, audit, lambda controller: controller.control(kind, audit), reopen=reopen)
        self._bind_audit(audit, ref_for(reply), action_id=reply["action_id"])
        return reply

    def _close_local(self, task_id, audit):
        with self.state.write(task=task_id) as tx:
            row = select_operation(tx._db, task_id)
            ref = ref_for(row)
            call = self.action_audit(tx, audit, ref)
            closed = tx.close_local(ref, invocation_id=call)
            in_flight = resolve_ref(tx._db, ref).active
        if controller := self.controller(task_id):
            controller.retire_when_idle.set()
            if not in_flight:
                controller.stop()
        return {**identity(ref), "action_id": None, "delivery": None, "task_closed": True,
                "native_close": "unconfirmed", "native_session_closed": False, "replayed": not closed,
                "in_flight": in_flight, "prompt_terminal": row["terminal_kind"] is not None,
                "write_status": "not_written", "write_status_scope": "business_action"}
