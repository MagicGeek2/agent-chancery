"""TaskService entry points for the Mode B state generation."""

from concurrent.futures import TimeoutError
from contextlib import contextmanager, nullcontext
import logging
import os
from pathlib import Path
import sqlite3
from threading import Condition, Event, Lock, Thread
import time
from uuid import uuid4

from chancery.providers import ADAPTED_EXECUTORS, CALLER_HOSTS, EXECUTOR_PROVIDERS
from chancery.agents.catalog import observation_stale
from chancery.agents.routes import program_file_identity, resolve_program, route_reference
from chancery.agents.models import model_catalog_path
from chancery.agents.subject import candidate_subject, subject
from chancery.api.caller_sessions import scheduling_caller
from chancery.api.identity import CallerIdentity, check_target_origin
from chancery.common import ToolError, fingerprint
from chancery.native import NativeError, compose_prompt
from chancery.native.env import clean_child_env
from chancery.policy import gate
from chancery.policy.overrides import admission_view
from chancery.policy.selection import (
    RouteBinding, check_delegation, check_provider_delegation, check_saved_selection, execution_disabled,
    resolve_permissions,
)
from chancery.policy.store import POLICY_LEASE, load_policy_snapshot, modeb_policy_lock, policy_snapshot
from chancery.state import StateBusy, StateError, is_maintenance_pending_error, is_terminal_state_error
from chancery.state.capacity import SchedulingCaller
from chancery.state.modeb_projection import (
    capacity_limits, capacity_refusal, delegation_fields, identity, native_binding, operation_subject,
    policy_capacity, ref_for, select_operation, tool_error,
    turn_record, wait_callback_diagnostic, wait_complete,
)
from chancery.state.modeb_schema import dump_json, load_json
from chancery.state.modeb_store import (
    AdmissionConflict, AuditCall, ModeBError, Ref, ReserveRequest, _same_payload, action_attempts, read_turn_config,
    resolve_ref, steer_scope, steer_status,
)

from . import codex_hygiene, delegation_state as ds, reads
from chancery.native.env import DelegationContext
from chancery.native.process import stop_owned_process
from chancery.state.types import AdmissionKey
from chancery.policy.selection import resolve_selection
from datetime import UTC, datetime
from .codex_projection import CodexModeBProjection as ModeBProjection
from .modeb_controller import ModeBController, codex_cancel_action


_ADMISSION_WRITE_TIMEOUT = 8.0
_LOG = logging.getLogger(__name__)


def _permission(provider, resolved):
    if provider == "codex":
        return f"{resolved.get('permissions.sandbox', 'native')}/{resolved.get('permissions.approval_policy', 'native')}"
    return resolved.get("permissions.mode")


class _GatedSettings(dict):
    """Carry the gate through native startup without changing the setting keys."""

    def __init__(self, plan):
        super().__init__(plan["resolved"])
        self.intent = plan["capability"]


class _RouteController(ModeBController):
    """Attach the program of the original launch to its turn readback."""

    def begin(self, ref, prompt, context, selection, audit):
        if self.provider in ("kimi", "grok") or self.native is None:
            binary = os.path.expanduser(self.service.settings.get(f"{self.provider}_binary") or self.provider)
            cwd = self.workspace if self.provider == "codex" else None
            path = resolve_program(binary, env=clean_child_env(), cwd=cwd)
            self._launch_program = (path, program_file_identity(path) if path is not None else None)
            self._program = None
        plan = selection["settings"]
        if "capability" in plan:
            plan["resolved"] = _GatedSettings(plan)
        return super().begin(ref, prompt, context, selection, audit)

    def _not_sent(self, ref, reason, audit, error):
        if self.provider == "agy" and reason == "auth_required":
            from chancery.agents.catalog import NativeObservation, utc_now

            route = self.service._route("agy")
            cache = self.service.settings.get("agent_observations")
            path, program_id = self._launch_program
            if cache and route and route.path == path:
                cache.record("agy", {"entry_id": route.entry_id, "path": path},
                             NativeObservation(utc_now(), auth="auth_required"), launch_identity=program_id)
        return super()._not_sent(ref, reason, audit, error)

    def _config_evidence(self, operation, fields, source):
        if source in ("acp_config_readback", "codex_settings_readback"):
            if self._program is None:
                path, file_id = self._launch_program
                if self.provider == "codex":
                    program = self.native.program
                    home = self.native._codex_home or self.service.settings.get("codex_home")
                else:
                    adapter = self.native.adapter
                    version = adapter.agent_info.get("version") if isinstance(adapter.agent_info, dict) else None
                    program = {"path": adapter.argv[0], "mode": "acp",
                               "version": version if isinstance(version, str) else None}
                    home = adapter.home_ref
                if (home and file_id and path == program["path"] and program_file_identity(path) == file_id
                        and (route := route_reference(self.provider, path, home))):
                    self._program = {**route, "mode": program["mode"], "identity": file_id,
                                     "version": program["version"]}
            if self._program is not None:
                fields = {**fields, "program": self._program}
            if source == "acp_config_readback":
                adapter = self.native.adapter
                route = self.service._route(self.provider)
                cache = self.service.settings.get("agent_observations")
                if self._program is not None and route is not None and cache is not None:
                    cache.record_acp_menu(route, self._program, adapter)
                _, names, efforts = adapter.session_model_menu()
                options = {key: values for key, values in (
                    ("model_options", list(dict.fromkeys(model for model, _ in names))),
                    ("reasoning_effort_options", list(efforts)),
                ) if values}
                # Menus are optional evidence. Keep room in the bounded turn
                # configuration for the effective settings and launch proof.
                try:
                    dump_json(options, limit=8 * 1024)
                except ValueError:
                    pass
                else:
                    fields = {**fields, **options}
        return super()._config_evidence(operation, fields, source)


def _dispatch_key(provider, workspace, instruction, request_key, context, model, constraints, reasoning_effort,
                  permissions, label, progress_interval_seconds, nested_delegation, intent=None):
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
    if intent:
        data["capability"] = intent
        legacy = None
    if nested_delegation == "deny":
        data["nested_delegation"] = "deny"
        legacy = None
    return AdmissionKey(provider, "dispatch", request_key, fingerprint(data), 2, legacy), normalized, options


_FINAL_WAIT_READ_SECONDS = 0.25


def _followup_key(provider, task_id, instruction, request_key, model, reasoning_effort):
    data = {"task_id": task_id, "instruction": instruction}
    if model is None and reasoning_effort is None:
        return AdmissionKey(provider, "followup", request_key, fingerprint(data), 1)
    data.update(model=model, reasoning_effort=reasoning_effort)
    return AdmissionKey(provider, "followup", request_key, fingerprint(data), 2)


def _verify_warm_binding(selection, binding, task_id):
    from chancery.agents.provider_bindings import verify_binding_identity

    drift = verify_binding_identity(selection.get("billing"), binding, stamped_ch=selection.get("api_channel"))
    if binding.channel_decision and binding.channel_decision.status == "quarantined":
        drift = drift or ("channel_binding_mismatch", "quarantined_channel")
    if drift:
        code, reason = drift
        raise ToolError(code, "Billing identity changed since this session started.",
                        provider=binding.provider, task_id=task_id, reason=reason)


class ModeBTaskService:
    def concurrency(self):
        with self._registry:
            return {"owned_tasks": len(self._controllers)}

    def controller(self, task_id):
        with self._registry:
            return self._controllers.get(task_id)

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

    @property
    def delegation_context(self):
        return getattr(self, "settings", {}).get("delegation_context", DelegationContext())

    def check_delegation(self, caller, provider, document=None, **refs):
        if provider in EXECUTOR_PROVIDERS and provider not in ADAPTED_EXECUTORS:
            raise ToolError("provider_unavailable", "Native adapter unavailable.", provider=provider,
                            reason="adapter_unavailable")
        context = self.delegation_context
        if document is None:
            if caller.family != provider and not context.depth:
                return None
            if not hasattr(self.state, "root"):
                return caller.check_delegation(provider, context=context, **refs)
            document, _ = self._load_policy()
        return caller.check_delegation(provider, rule=document.same_family, context=context,
                                       parent_origin=self.confirmed_parent_origin, **refs)

    def _resolve_dispatch(self, db, policy, provider, caller, intent, *, caller_origin=None,
                          catalog_path=None, **options):
        """Keep explicit selections pinned. Tier-only dispatch may use the fresh native menu."""
        from chancery.agents import provider_bindings

        if intent is None or not (intent or policy.capabilities):
            with self.state.read() if db is None else nullcontext(db) as snapshot:
                binding = provider_bindings.resolve_provider_binding(
                    snapshot, policy, provider, route_id=options["binding"].route_id, env=self.settings.get("env"),
                )
            if binding.admission_conflict:
                raise ToolError("binding_conflict", "Resolve the active billing identity before dispatch.",
                                provider=provider, reason=binding.admission_conflict)
            return resolve_selection(policy, provider, **options)

        from chancery.usage.budget import policy_usage

        request = gate.request_for(self, caller, intent)
        plans = gate.resolve_plans(policy, provider, request, options)
        service = self.settings.get("quota_service")
        now = service.utc_clock() if service else datetime.now(UTC)
        with self.state.read() if db is None else nullcontext(db) as snapshot:
            usage = policy_usage(snapshot, policy, now, providers=(provider,), state_root=self.state.root)
            quota = service.read(policy, usage, (provider,), db=snapshot).get(provider, {}) if service else {}
            quota = gate.native_quota(service, provider, quota, policy=policy, db=snapshot)
            pbind = provider_bindings.resolve_provider_binding(
                snapshot, policy, provider, route_id=options["binding"].route_id, quota_report=quota,
                env=self.settings.get("env"),
            )
        binding_blocker = pbind.admission_blocker
        observation = options.get("observation")
        fresh = observation if observation is not None and not observation_stale(observation) else None
        choices = {}
        for selection in plans:
            resolved = selection["settings"]["resolved"]
            blocker = binding_blocker
            if caller_origin and blocker is None:
                try:
                    check_target_origin(provider, caller_origin, candidate_subject(
                        provider, options["binding"].route_id, resolved.get("model"), fresh, override_path=catalog_path))
                except ToolError as exc:
                    blocker = exc.code
            target = gate.candidate(provider, resolved.get("model"), resolved.get("reasoning_effort"), quota,
                                    usage.get(provider, {}), policy.budget.get(provider), blocker=blocker,
                                    now=now.timestamp(),
                                    override_path=catalog_path, billing_model=pbind.billing_model)
            choices.setdefault(target, selection)
        outcome = gate.choose(policy.capabilities, list(choices), request)
        selected = choices[outcome.selected]
        # Mode B persists the settings plan under a closed selection envelope.
        selected["settings"]["capability"] = {**request.intent(), **gate.decision_fields(outcome)}
        return selected


    def __init__(self, state, settings, *, clock=time.monotonic, native_sources=None):
        self.state, self.settings, self.clock = state, settings, clock
        self.instance_id = str(uuid4())
        self.stopped, self.usage_wake = Event(), Event()
        self._changed, self._registry, self._version = Condition(), Lock(), 0
        self._controllers = {}
        self.admission_store = state.admission_store
        self.steering_available = True
        self.evidence_store = None
        self.native_observer = None
        self.codex_observations = None
        self._history_threads = set()
        self._pending_startup = set()
        self._history_recovery = set()
        self._history_result_requests = set()
        self._history_process_seen = set()
        self._writer_exit_scans_enabled = False
        self._writer_exit_index = 0
        self._writer_exit_scan_ns = 0
        self.modeb_projection = ModeBProjection(state, live=self._live, transport=self._transport,
                                               native_sources=native_sources,
                                               register_source_root=self._register_source_root)
        self.modeb_projection.access_check = self._read_access
        self._unsubscribe = state.changes.subscribe(self.changed)

    def _live(self, ref):
        controller = self.controller(ref.task_id)
        if controller is None:
            return None
        current = controller.live(ref)
        if current is None and controller.current.operation_id == ref.operation_id:
            return {"epoch": controller.epoch, "through_seq": 0, "progress": {}}
        return current

    def _transport(self, ref, connection_id, epoch):
        controller = self.controller(ref.task_id)
        if (controller is None or controller.current != ref or controller.epoch != epoch or controller.stopping.is_set()
                or ref.turn_id is not None and controller.connection != connection_id):
            return None
        native = controller.native
        if native is None or controller.current != ref or ref.turn_id is not None and controller.connection != connection_id:
            return None
        return native._server.transport if ref.provider == "codex" else native.transport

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

    def _recovery_candidates(self, task_id=None):
        with self.state.read() as db:
            return db.execute("""
                SELECT t.task_id,o.operation_id,b.turn_id,o.provider,t.owner_epoch,
                       json_extract(b.terminal_basis,'$.source')='process'
                       AND json_extract(b.terminal_basis,'$.event')='original_native_process_exit' AS process_terminal
                FROM capacity c JOIN operation o ON o.id=c.op
                JOIN task t ON (t.id,t.provider)=(o.task,o.provider)
                LEFT JOIN turn b ON b.op=o.id
                WHERE (?1 IS NULL OR t.task_id=?1) AND (
                  (o.is_current=1 AND c.state<>'released' AND o.active=1 AND (t.owner_id IS NOT NULL OR b.turn_id IS NOT NULL)
                   AND (json_extract(t.head,'$.recovering') IS NOT o.operation_id
                        OR o.provider='codex'
                        OR NOT EXISTS(SELECT 1 FROM action a WHERE a.op=o.id AND a.kind='prompt')))
                  OR (o.provider='codex' AND o.active=0 AND (b.terminal_kind='completed'
                      OR (json_extract(b.terminal_basis,'$.source')='process'
                          AND json_extract(b.terminal_basis,'$.event')='original_native_process_exit'))
                      AND coalesce(json_extract(b.attribution,'$.final'),0)=0
                      AND coalesce(json_extract(t.head,'$.closed'),0)=0)
                )
                ORDER BY t.id,o.is_current DESC,o.id
            """, (task_id,)).fetchall()

    def start_recovery(self):
        # Revalidate under the task lease before entering the native reader.
        histories = {}
        for item in self._recovery_candidates():
            ref = ref_for(item)
            if ref.provider == "codex" and ref.turn_id:
                with self.state.read() as db:
                    original = native_binding(turn_record(db, ref))
                if original.client_user_message_id:
                    histories.setdefault(ref.task_id, []).append(item)
                    continue
            self._pending_startup.add(ref)
            try:
                self._claim_orphan(item)
            finally:
                self._pending_startup.discard(ref)
        for first, *remaining in histories.values():
            self._observe_history(first, remaining=tuple(remaining))
        with self.state.read() as db:
            has_journals = db.execute(
                "SELECT 1 FROM state_meta WHERE ns='inventory' "
                "AND (k GLOB 'probe/qejournal-*' OR k GLOB 'probe/cash-*') LIMIT 1",
            ).fetchone() is not None
        if has_journals:
            from chancery.state.maintenance import reconcile_quota_journals

            reconcile_quota_journals(self.state)
        self._writer_exit_scans_enabled = True
        if self.native_observer is not None:
            self.native_observer()
        self.changed()

    def _observe_history(self, item, *, remaining=()):
        from chancery.native.transport import observe_transport_start
        from .observations import CodexObservationBudget

        if self.codex_observations is None:
            self.codex_observations = CodexObservationBudget(time.monotonic)
        budget = self.codex_observations
        ref = ref_for(item)
        with self._registry:
            if ref in self._history_recovery:
                return
            self._history_recovery.add(ref)
            if dict(item).get("process_terminal"):
                self._history_process_seen.add(ref)

        def grant(slot, attempt=1, candidate=item):
            transport = None

            def started(opened):
                nonlocal transport
                transport = opened
                budget.started(slot)
                opened.track_observation_processes()

            def diagnose(status, processes, quarantine):
                from chancery.hosts import write_busy

                verified_alive = status.name == "ALIVE"
                diagnostic = {
                    "v": 1, "turn_id": ref.turn_id,
                    "code": "native_observation_cleanup_incomplete" if verified_alive else "native_observation_exit_unverified",
                    "process_exited": False if verified_alive else None,
                    "slot_retained": verified_alive, "processes": processes[:32],
                }
                if quarantine is not None:
                    diagnostic["quarantine_seconds"] = quarantine
                try:
                    with self.state.write(timeout=.025) as tx:
                        tx.put_meta("collector", f"native-observation/{ref.operation_id}", diagnostic)
                except sqlite3.Error as exc:
                    if not write_busy(exc):
                        _LOG.warning("Failed to persist Codex observation diagnostic for %s: %s", ref.operation_id, exc)
                except (StateError, OSError) as exc:
                    if is_terminal_state_error(exc):
                        _LOG.warning("Skipping Codex observation diagnostic after terminal state change: %s", exc)

            def run():
                retry = None
                terminal_state = False
                try:
                    with observe_transport_start(started):
                        observation = self._claim_orphan(candidate) if not self.stopped.is_set() else None
                    if observation in ("retry", "retry_blocked") and not self.stopped.is_set():
                        with self.state.read() as db:
                            current = select_operation(db, ref.task_id, operation_id=ref.operation_id)
                        recoverable_answer = self._recoverable_codex_answer(current)
                        if ref_for(current) == ref and attempt < 3 and (
                                recoverable_answer or current["active"] and not current["terminal_kind"]):
                            retry = {**dict(candidate), "owner_epoch": current["owner_epoch"]}
                        elif (observation == "retry" and ref_for(current) == ref and recoverable_answer
                              and current["active"] and not self.stopped.is_set()):
                            with self.state.write(task=ref, epoch=current["owner_epoch"]) as tx:
                                reason = load_json(current["attribution"]).get("reason") or "native_final_answer_missing"
                                if not self.stopped.is_set():
                                    tx.finish_codex_answer(ref, reason=reason)
                except StateError as exc:
                    if is_terminal_state_error(exc):
                        terminal_state = True
                        _LOG.warning("Stopping Codex history observation after terminal state change: %s", exc)
                    elif not (self.stopped.is_set() or is_maintenance_pending_error(exc) or isinstance(exc, StateBusy)):
                        raise
                finally:
                    budget.release(slot, inspect=transport.observation_exit if transport is not None else None,
                                   diagnose=diagnose)
                    with self._registry:
                        self._history_threads.discard(worker)
                        if retry is None or terminal_state or self.stopped.is_set():
                            self._history_recovery.discard(ref)
                        else:
                            budget.submit(time.monotonic() + .25 * attempt,
                                          lambda slot: grant(slot, attempt + 1, retry))
                    if remaining and retry is None and not terminal_state and not self.stopped.is_set():
                        try:
                            with self.state.read() as db:
                                next_row = select_operation(db, ref.task_id, operation_id=remaining[0]["operation_id"])
                            self._observe_history(next_row, remaining=remaining[1:])
                        except StateError as exc:
                            if is_terminal_state_error(exc):
                                _LOG.warning("Stopping queued Codex history observations after terminal state change: %s", exc)
                            elif not (self.stopped.is_set() or is_maintenance_pending_error(exc) or isinstance(exc, StateBusy)):
                                raise
                    self.changed()

            worker = Thread(target=run, name="codex-history", daemon=True)
            with self._registry:
                if self.stopped.is_set():
                    self._history_recovery.discard(ref)
                    budget.release(slot)
                    return
                self._history_threads.add(worker)
                worker.start()

        budget.submit(time.monotonic(), grant)

    def _claim_orphan(self, item):
        from chancery.hosts import READ_WRITE_TIMEOUT, retry_busy

        ref = ref_for(item)
        lease = self.state.leases.try_acquire("task", ref.task_id, owner_id=self.instance_id)
        if lease is None:
            return
        with lease:
            with self.state.read() as db:
                row = select_operation(db, ref.task_id, operation_id=ref.operation_id)
                if ref_for(row) != ref or row["owner_epoch"] != item["owner_epoch"]:
                    return
                # A settled answer without an original message key cannot
                # be observed. Reclaiming it would only advance the epoch.
                if not row["active"] and (not self._recoverable_codex_answer(row)
                        or not native_binding(turn_record(db, ref)).client_user_message_id):
                    return

            if not row["active"]:
                def claim_answer():
                    with self.state.write(task=ref, timeout=READ_WRITE_TIMEOUT) as tx:
                        latest = select_operation(tx._db, ref.task_id)
                        requested = select_operation(tx._db, ref.task_id, operation_id=ref.operation_id)
                        if latest["active"] or requested["active"] or not self._recoverable_codex_answer(requested):
                            return False
                        tx.claim_owner(ref.task_id, row["owner_epoch"], lease=lease)
                        return True
                if retry_busy(claim_answer, time.monotonic() + 5):
                    return self._recover_orphan(ref, lease)
                return
            def claim():
                with self.state.write(task=ref, timeout=READ_WRITE_TIMEOUT) as tx:
                    tx.claim_owner(ref.task_id, row["owner_epoch"], lease=lease, recovering=ref)

            retry_busy(claim, time.monotonic() + 5)
            return self._recover_orphan(ref, lease)

    @staticmethod
    def _recoverable_codex_answer(row):
        return (row["provider"] == "codex" and (row["terminal_kind"] == "completed"
                or ModeBTaskService._process_terminal(load_json(row["terminal_basis"] or "{}")))
                and not load_json(row["attribution"]).get("final") and not load_json(row["head"]).get("closed"))

    @staticmethod
    def _process_terminal(basis):
        return basis.get("source") == "process" and basis.get("event") == "original_native_process_exit"

    def _resume_process_answer(self, head):
        if head.get("provider") == "codex" and not head.get("final") and self._process_terminal(head.get("terminal_basis") or {}):
            self._resume_history_on_result(head["task_id"], head["turn_id"])

    def _recover_orphan(self, ref, lease):
        from chancery.native.process import ProcessExit

        # An armed write is indeterminate after owner loss. claim_owner
        # already fenced it. Only an absent prompt action proves zero bytes.
        with self.state.read() as db:
            row = select_operation(db, ref.task_id, operation_id=ref.operation_id)
            if ref.turn_id and ref.provider != "codex":
                from chancery.permissions.modeb import interaction_heads, pending_capture

                waiting = interaction_heads(db, ref, reply_available=False)
                captures = [pending_capture(db, ref, item["request_id"], row["workspace"]) for item in waiting
                            if item["evidence_complete"] and not item.get("review_sha256")
                            and item["state"] in ("pending", "not_sent")]
            else:
                captures = []
        for capture in captures:
            with self.state.write(task=ref) as tx:
                capture.record(tx)
        observation = None
        if ref.turn_id and ref.provider == "codex" and not load_json(row["head"]).get("closed"):
            from .observations import read_original_history

            with self.state.read() as db:
                original = native_binding(turn_record(db, ref))
            if original.client_user_message_id:
                observation = read_original_history(self, lease, ref, original, row)
                with self.state.read() as db:
                    row = select_operation(db, ref.task_id, operation_id=ref.operation_id)
        if observation is not None:
            if observation.blocked:
                return "retry_blocked" if observation.retryable else None
            if observation.retryable:
                return "retry"
            if observation.active or observation.writer_state is ProcessExit.ALIVE:
                return None
        if ref.turn_id and row["prompt_phase"] and row["active"] and not row["terminal_kind"]:
            self._confirm_writer_exit(ref, lease, timeout=None,
                                      verified_binding=original if observation is not None and
                                      observation.writer_state is ProcessExit.EXITED else None)
            if observation is not None:
                with self._registry:
                    self._history_process_seen.add(ref)
        elif row["active"] and row["terminal_kind"] == "completed" and ref.provider == "codex":
            with self.state.write(task=ref) as tx:
                tx.finish_codex_answer(ref, reason="owner_lease_unavailable")
        elif row["prompt_phase"] is None and not row["terminal_kind"] and not ref.turn_id:
            with self.state.write(task=ref) as tx:
                tx.fail_unarmed_prompt(ref, "owner_lost_before_prompt", lease=lease)

    def _confirm_writer_exit(self, ref, lease, *, timeout=.025, verified_binding=None):
        from chancery.native.process import ProcessExit, native_writer_state, writer_needs_exit_census
        from chancery.state.modeb_store import TerminalEvidence

        def eligible(row):
            retirement = load_json(row["facts"]).get("retirement") or {}
            cleanup = retirement.get("cleanup", {})
            stage = load_json(row["progress"]).get("stage", {}) if row["progress"] is not None else {}
            native_history = stage.get("native_history") or {}
            head_closed = load_json(row["head"]).get("closed") is True
            has_recovered_active = stage.get("recovered_active_history") is not None
            history_active = row["provider"] == "codex" and not row["cancel_requested"] and has_recovered_active
            codex_terminated_unconfirmed = (
                row["provider"] == "codex"
                and retirement.get("state") == "closed"
                and cleanup.get("controller_terminated") is True
                and cleanup.get("process_group_exited") is True
                and cleanup.get("resources_released") is True
                and not has_recovered_active
                and (
                    head_closed
                    or (
                        native_history.get("code") == "native_history_terminal_unconfirmed"
                        and native_history.get("owner_epoch") == row["owner_epoch"]
                    )
                )
            )
            return (row["active"] and row["is_current"] and row["terminal_kind"] is None
                    and row["prompt_phase"] in ("sent", "confirmed")
                    and (cleanup.get("controller_terminated") is not True or codex_terminated_unconfirmed)
                    and not history_active)

        with self.state.read() as db:
            row = select_operation(db, ref.task_id, operation_id=ref.operation_id, turn_id=ref.turn_id, provider=ref.provider)
            if not eligible(row):
                return
            original = native_binding(turn_record(db, ref))
        if (original.native_turn_id is None or original != verified_binding
                and native_writer_state(original.writer_process_identity) is not ProcessExit.EXITED):
            return
        basis = {"source": "process", "event": "original_native_process_exit", "native_state": "interrupted",
                 "reason": "original_native_process_exited", "source_ref": {"connection_id": original.connection_id}}
        with self.state.write(task=ref, timeout=timeout) as tx:
            lease.verify()
            row = select_operation(tx._db, ref.task_id, operation_id=ref.operation_id,
                                   turn_id=ref.turn_id, provider=ref.provider)
            if eligible(row) and native_binding(turn_record(tx._db, ref)) == original:
                if ref.provider == "agy" and writer_needs_exit_census(original.writer_process_identity):
                    tx.record_writer_exit(ref, original, lease=lease)
                    return
                if row["cancel_requested"] and tx._db.execute("""
                    SELECT 1 FROM action a JOIN operation o ON o.id=a.op
                    WHERE o.operation_id=? AND a.kind='cancel' AND a.phase IN ('sent','confirmed')
                        AND json_extract(a.receipt,'$.attempts[#-1].basis')='original_process_signal'
                """, (ref.operation_id,)).fetchone():
                    basis["source_ref"]["cancel_signal"] = True
                if load_json(row["facts"]).get("retirement", {}).get("cleanup", {}).get("controller_terminated") is True:
                    basis["source_ref"]["controller_terminated"] = True
                tx.record_terminal(ref, TerminalEvidence("interrupted", original, basis), outcome="unknown")

    def _recheck_exited_writers(self):
        from chancery.hosts import write_busy

        with self.state.read() as db:
            rows = db.execute("""
                SELECT o.id,t.task_id,o.operation_id,b.turn_id,o.provider,t.owner_epoch,
                       json_extract(b.terminal_basis,'$.source')='process'
                       AND json_extract(b.terminal_basis,'$.event')='original_native_process_exit' AS process_terminal
                FROM capacity c JOIN operation o ON o.id=c.op
                JOIN task t ON (t.id,t.provider)=(o.task,o.provider) JOIN turn b ON b.op=o.id
                JOIN action a ON a.op=o.id AND a.kind='prompt'
                WHERE o.id>? AND b.native_turn IS NOT NULL AND (
                    (c.state<>'released' AND o.active=1 AND o.is_current=1 AND b.terminal_kind IS NULL
                     AND a.phase IN ('sent','confirmed')
                     AND json_type(b.binding,'$.writer_process_identity')='object'
                     AND (
                          (coalesce(json_type(o.facts,'$.retirement.cleanup.controller_terminated'),'')<>'true'
                           AND NOT (
                               o.provider='codex'
                               AND json_extract(b.progress,'$.stage.recovered_active_history') IS NOT NULL
                               AND NOT EXISTS(
                                   SELECT 1 FROM action ca WHERE ca.op=o.id AND ca.kind='cancel'
                                   AND ca.phase IN ('sent','confirmed')
                               )
                           ))
                          OR (o.provider='codex'
                              AND json_extract(o.facts,'$.retirement.state')='closed'
                              AND json_type(o.facts,'$.retirement.cleanup.controller_terminated')='true'
                              AND json_type(o.facts,'$.retirement.cleanup.process_group_exited')='true'
                              AND json_type(o.facts,'$.retirement.cleanup.resources_released')='true'
                              AND json_extract(b.progress,'$.stage.recovered_active_history') IS NULL
                              AND (json_type(t.head,'$.closed')='true'
                                   OR (json_extract(b.progress,'$.stage.native_history.code')='native_history_terminal_unconfirmed'
                                       AND json_extract(b.progress,'$.stage.native_history.owner_epoch')=t.owner_epoch)))
                     )
                     AND (json_extract(t.head,'$.recovering')=o.operation_id
                          OR o.provider='codex' AND json_extract(o.facts,'$.retirement.state')='closed'
                          OR o.provider<>'codex' AND t.owner_id IS NOT NULL))
                    OR (o.provider='codex' AND o.is_current=1 AND c.state='released'
                        AND json_extract(b.terminal_basis,'$.source')='process'
                        AND json_extract(b.terminal_basis,'$.event')='original_native_process_exit'
                        AND coalesce(json_extract(b.attribution,'$.final'),0)=0
                        AND coalesce(json_extract(t.head,'$.closed'),0)=0)
                )
                ORDER BY o.id LIMIT 8
            """, (self._writer_exit_index,)).fetchall()
        self._writer_exit_index = rows[-1]["id"] if len(rows) == 8 else 0
        for row in rows:
            if self.stopped.is_set():
                break
            ref = ref_for(row)
            try:
                with self._registry:
                    observing = ref in self._history_recovery or ref.task_id in self._controllers
                    read_process_terminal = row["process_terminal"] and ref not in self._history_process_seen
                if not observing:
                    if read_process_terminal:
                        self._observe_history(row)
                    elif not row["process_terminal"] and (
                            lease := self.state.leases.try_acquire("task", ref.task_id, owner_id=self.instance_id)):
                        with lease:
                            self._confirm_writer_exit(ref, lease)
            except (ModeBError, sqlite3.OperationalError) as exc:
                if not (exc.code == "busy" if isinstance(exc, ModeBError) else write_busy(exc)):
                    raise

    def sample_native(self, now):
        from chancery.hosts import write_busy

        with self._registry:
            controllers = tuple(self._controllers.values())
        deadlines = [due for controller in controllers if (due := controller.sample_native(now)) is not None]
        if not self._writer_exit_scans_enabled:
            return min(deadlines, default=None)
        if now >= self._writer_exit_scan_ns:
            self._writer_exit_scan_ns = now + 2_000_000_000
            try:
                self._recheck_exited_writers()
            except StateError as exc:
                if is_terminal_state_error(exc):
                    self._writer_exit_scans_enabled = False
                    _LOG.warning("Stopping exited-writer scan after terminal state change: %s", exc)
                    return min(deadlines, default=None)
                if not (is_maintenance_pending_error(exc) or isinstance(exc, StateBusy)
                        or (isinstance(exc, ModeBError) and exc.code == "busy")):
                    _LOG.warning("Deferring exited-writer scan after state error: %s", exc)
            except (sqlite3.Error, OSError) as exc:
                if not write_busy(exc):
                    _LOG.warning("Deferring exited-writer scan after storage error: %s", exc)
        return min([self._writer_exit_scan_ns, *deadlines])

    def stop_observing(self):
        self.stopped.set()
        self.usage_wake.set()
        self.changed()

    def close(self):
        self.stop_observing()
        if self.codex_observations is not None:
            self.codex_observations.stop()
            self.codex_observations.join(1)
        with self._registry:
            readers = tuple(self._history_threads)
        for reader in readers:
            reader.join(4)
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
        try:
            if (controller.provider == "codex" and not self.stopped.is_set() and controller.current.turn_id
                    and getattr(controller.native, "_eof", False)):
                with self.state.read() as db:
                    row = select_operation(db, controller.task_id)
                # A failed partial turn/start does not establish a native turn.
                # Preserve its original unknown receipt until explicit or cold recovery.
                written = row["prompt_phase"] in ("sent", "confirmed")
                if (ref_for(row) == controller.current and row["owner_epoch"] == controller.epoch
                        and ((row["active"] and written) or self._recoverable_codex_answer(row))):
                    self._observe_history(row)
        except (StateError, sqlite3.Error, OSError) as exc:
            if is_terminal_state_error(exc):
                _LOG.warning("Skipping post-EOF Codex history observation after terminal state change: %s", exc)
        finally:
            self.changed()

    def call(self, tool, args, audit=None):
        try:
            if tool in ("dispatch", "followup", "status", "wait"):
                return getattr(self, tool)(audit=audit, **args)
            if tool == "tasks":
                return reads.tasks_page(self, audit=audit, **args)
            if tool == "result":
                result = reads.result(self, audit, **args)
                if (result.get("source") == "answer" and result.get("provider") == "codex"
                        and result.get("prompt_terminal") and not result.get("final") and not args.get("offset")):
                    self._resume_history_on_result(result["task_id"], result["turn_id"])
                return result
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

    def _resume_history_on_result(self, task_id, turn_id):
        with self._registry:
            if task_id in self._controllers or any(ref.task_id == task_id for ref in self._history_recovery):
                return
        candidates = [item for item in self._recovery_candidates(task_id)
                      if item["provider"] == "codex" and item["turn_id"]]
        if not any(item["turn_id"] == turn_id for item in candidates):
            return
        key = tuple(ref_for(item) for item in candidates)
        with self._registry:
            if key in self._history_result_requests:
                return
            self._history_result_requests.add(key)
        self._observe_history(candidates[0], remaining=tuple(candidates[1:]))

    def caller_for(self, audit):
        if audit is None:
            return None
        if isinstance(scheduling := getattr(audit, "scheduling", None), SchedulingCaller):
            return scheduling
        if not isinstance(audit, AuditCall):
            return scheduling_caller(audit)
        family = audit.identity.get("caller_family") or "unknown"
        connection_key = fingerprint([self.state.generation.state_root_id, family, "connection", audit.connection_id])
        eligible = family in CALLER_HOSTS
        return SchedulingCaller(family, connection_key, "connection", burst_eligible=eligible,
                                connection_key=connection_key)

    @staticmethod
    def _identity(audit):
        if isinstance(audit, AuditCall):
            return CallerIdentity(audit.identity.get("caller_family") or "unknown", "audit")
        return audit.caller if audit is not None else CallerIdentity("unknown", "uninitialized")

    def _load_policy(self):
        snapshot = policy_snapshot(self.state)
        return snapshot.document, snapshot.revision

    def reviewed_task_origin(self, task_id):
        with self.state.read() as db:
            try:
                row = self._followup_source(db, task_id)
            except ToolError as exc:
                if exc.code != "task_not_found":
                    raise
                raise ToolError("reviewed_task_not_found", "The reviewed task does not exist.",
                                reviewed_task_id=task_id) from exc
        return self._confirmed_origin(row)

    def confirmed_parent_origin(self, family, context):
        # A host name or a model supplied by the client is never vendor evidence.
        if not context.parent_task_id:
            return None
        with self.state.read() as db:
            try:
                row = select_operation(db, context.parent_task_id, provider=family)
            except ToolError as exc:
                if exc.code not in ("task_not_found", "binding_mismatch"):
                    raise
                return None
        parent = delegation_fields(row).get("delegation", {})
        if (not row["active"] or row["terminal_kind"] is not None or row["prompt_phase"] not in ("sent", "confirmed")
                or parent.get("delegation_depth") != context.depth or parent.get("nested_delegation") != "allow"):
            return None
        return self._confirmed_origin(row)

    def _confirmed_origin(self, row):
        fact = self._operation_subject(row)["model_origin"]
        if row["provider"] == "dsh" and row["turn_id"] and row["connection_id"] and not fact["value"]:
            from chancery.state.modeb_projection import effective_fact

            config = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
            observed = effective_fact(row, config, "model")
            if observed.get("source"):
                return gate.candidate_origin(observed.get("value"), "dsh",
                                             override_path=model_catalog_path(self.state.root))
        return fact["value"] if fact["level"] == "native_confirmed" else None

    def _operation_subject(self, row):
        config = read_turn_config(row["config"], row["selection"], row["operation_id"], row["connection_id"])
        return operation_subject(row, config, override_path=model_catalog_path(self.state.root))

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
    def _policy(self, *, new_operation=False):
        # Keep the shared in-flight prompt/reply/steer validation permanent-only.
        with modeb_policy_lock(self.state):
            with self.state.read() as db:
                snapshot = load_policy_snapshot(self.state.root, db)
                if new_operation:
                    snapshot = admission_view(snapshot, db)
            yield snapshot

    @contextmanager
    def _dispatch_policy(self, key):
        # A concurrent admission can commit while its native launch still holds the policy lease.
        deadline = time.monotonic() + 5
        while (lease := self.state.leases.try_acquire("policy", POLICY_LEASE)) is None:
            if replay := self.admission_store.replay(key):
                policy_snapshot(self.state)
                yield None, replay
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ToolError("busy", "The Mode B policy is busy")
            time.sleep(min(.01, remaining))
        with lease:
            with self.state.read() as db:
                snapshot = load_policy_snapshot(self.state.root, db)
                replay = self.admission_store.replay(key, db=db)
                if replay is None:
                    snapshot = admission_view(snapshot, db)
            yield snapshot, replay

    def _route(self, provider):
        routes = self.settings.get("agent_routes")
        if routes is not None and provider not in routes:
            raise ToolError("provider_unavailable", "Provider is absent from this registration", provider=provider)
        return routes.get(provider) if routes is not None else None

    def _selection(self, policy, provider, *, model, reasoning_effort, workspace=None, permissions=None,
                   previous=None, prior_selection=None, progress=None, caller_origin=None, identity=None, intent=None,
                   check_launch=True):
        prior = prior_selection or {}
        prior_plan = prior.get("settings", {}).get("resolved", {})
        confirmed = (read_turn_config(previous["config"], previous["selection"], previous["operation_id"],
                                      previous["connection_id"]).get("effective", {}) if previous is not None else {})
        fields = confirmed.get("fields", confirmed)
        if provider in ("kimi", "dsh"):
            # The attach menu uses server-confirmed option IDs. Journal model
            # and step settings describe execution and can use different IDs.
            fields = {**fields, **{name: fact for name in ("model", "reasoning_effort")
                                  if isinstance(fact := confirmed.get(name), dict)
                                  and fact.get("level") == "server_reported"}}
        confirmed = fields
        binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
        catalog, route = self.settings.get("agent_observations"), self._route(provider)
        if route is not None and check_launch:
            from chancery.agents import PROBE_REASONS
            from chancery.agents.probe import check_launch as validate_launch
            from chancery.agents.routes import path_failure

            failure = path_failure(route.path)
            if failure is None:
                _, failure = validate_launch(route, route.path, workspace)
            if reason := PROBE_REASONS.get(failure):
                raise ToolError("provider_unavailable", "The registered provider program cannot be launched.",
                                provider=provider, reason=reason)
        observation = catalog.get(route) if catalog is not None and route is not None else None
        cli = None
        if provider == "agy" and route is not None and (lookup := self.settings.get("agy_catalog_lookup")):
            menu, cli = lookup(route)
            observation = self.settings["agy_catalog_merge"](observation, menu)
        if provider in ("agy", "grok") and observation is not None and observation.auth == "auth_required":
            raise ToolError("provider_unavailable", "The original provider requires authentication.",
                            provider=provider, reason="auth_required")
        if cli is not None:
            requested = model if model is not None else getattr(policy.document.defaults.get(provider), "model", None)
            if (requested is not None
                    and any(item["combination_id"] == requested for item in cli["items"])
                    and (observation is None or observation.alias(requested) is None)):
                raise ToolError("model_combination_unavailable", "The agy combination ID has no verified ACP mapping.",
                                provider=provider, reason="agy_acp_combination_unverified",
                                read={"tool": "info", "arguments": {"section": "agents", "provider": provider}})
        if provider == "codex" and route is not None and (lookup := self.settings.get("codex_catalog_lookup")):
            observation = lookup(route, workspace=workspace)
            if observation is not None and observation_stale(observation):
                observation = None
        selection = self._resolve_dispatch(
            None, policy.document, provider, identity, intent, binding=binding, permission_request=permissions,
            saved_permission=_permission(provider, prior_plan) if previous is not None else None,
            original_route_id=prior.get("route_id"), model=model, reasoning_effort=reasoning_effort,
            confirmed=confirmed, observation=observation, progress_interval_seconds=progress,
            followup=previous is not None, caller_origin=caller_origin, catalog_path=policy.catalog_path,
        )
        if caller_origin and "capability" not in selection["settings"]:
            target = selection["settings"]["resolved"].get("model")
            fresh = observation if observation is not None and not observation_stale(observation) else None
            check_target_origin(provider, caller_origin, candidate_subject(
                provider, binding.route_id, target, fresh, override_path=policy.catalog_path))
        return {**selection, "policy_revision": policy.revision, "route_id": binding.route_id}

    @contextmanager
    def admission_write(self, *, task=None, epoch=None, control=False):
        """Fail closed on writer contention before arming an external side effect."""
        from chancery.state import write_busy

        try:
            with self.state.write(task=task, epoch=epoch, timeout=_ADMISSION_WRITE_TIMEOUT) as tx:
                yield tx
        except (sqlite3.OperationalError, ModeBError) as exc:
            if not write_busy(exc) and getattr(exc, "code", None) != "busy":
                raise
            target = identity(task) if control else {}
            raise ToolError("audit_unavailable",
                            "SQLite remained busy. The service sent no native input. Retry the original operation with the original request key.",
                            reason="state_write_busy", accepted=False, prompt_write="not_started",
                            this_call_may_have_sent=False, **target) from exc

    def _prepare_soft_hold(self, policy, request):
        """Read-only precomputation of live ProviderBinding, soft-hold USD/CNY/pp, API channel & headroom before BEGIN IMMEDIATE."""
        from decimal import Decimal
        from zoneinfo import ZoneInfo
        from chancery.agents import provider_bindings
        from chancery.agents.quota import NATIVE_SOURCES, agy_quota_group
        from chancery.agents.subscription_tags import resolve_dispatch_tag
        from chancery.common import utc_microseconds
        from chancery.usage.budget import policy_usage
        from chancery.usage.economics_cli import (
            _extract_live_window_pcts,
            _remaining_cash_bounds,
            _remaining_cash_windows,
            _slot_economics_index,
            read_backtest_passed_tags,
        )
        from chancery.usage.estimator import EstimatorCorpus
        from chancery.usage.evidence import iter_usage_evidence
        from chancery.usage.pricing import Pricing
        from chancery.usage.quota_economics import _read_operation_intervals
        from chancery.agents.quota_signals import US

        provider = request.key.provider
        service = self.settings.get("quota_service")
        now = service.utc_clock() if service is not None else datetime.now(UTC)
        now_us = utc_microseconds(now)
        since_us = now_us - 28 * 86400 * US
        doc = policy.document
        state_root = getattr(self.state, "root", None)
        pricing = (
            Pricing.for_state_root(state_root, preferences=doc.pricing)
            if state_root is not None else Pricing(preferences=doc.pricing)
        )
        resolved = (request.selection.get("settings") or {}).get("resolved") or {}
        model = resolved.get("model")
        effort = resolved.get("reasoning_effort")
        cap_meta = (request.selection.get("settings") or {}).get("capability") or {}
        task_tier = cap_meta.get("task_tier") if isinstance(cap_meta.get("task_tier"), str) else None
        est_ctx = cap_meta.get("estimated_context_tokens") if isinstance(cap_meta.get("estimated_context_tokens"), int) else None
        group = (agy_quota_group(model, override_path=policy.catalog_path) or "gemini") if (provider == "agy" and model) else "default"
        route_id = request.selection.get("route_id")

        with self.state.read() as db:
            pbind = provider_bindings.resolve_provider_binding(
                db, doc, provider, route_id=route_id, env=self.settings.get("env"), pricing=pricing,
            )
            if pbind.admission_conflict:
                raise ToolError(
                    "binding_conflict",
                    "Active billing mode could not be determined due to conflicting CC Switch and native evidence.",
                    provider=provider, reason=pbind.admission_conflict,
                )
            bm = pbind.billing_model
            tag = pbind.subscription_tag or request.selection.get("subscription_tag")
            if bm == "subscription" and not tag:
                tag = resolve_dispatch_tag(db, doc, provider, route_id=route_id).get("subscription_tag") or f"{provider}-default"
            elif not tag:
                tag = f"{provider}-default"
            budget = doc.budget.get(provider)
            has_cash_cap = bool(budget and budget.has_cash_limit())
            has_channels = provider in doc.api_channels
            ch_decision = pbind.channel_decision if bm == "payg" else None
            if bm == "payg":
                if ch_decision is not None and ch_decision.status == "conflict":
                    raise ToolError(
                        "channel_binding_mismatch",
                        "Conflicting API channel evidence; verify CC Switch and channel bindings.",
                        provider=provider, reason=ch_decision.conflict_reason or "channel_conflict",
                    )
                if request.selection.get("auto_routed_from") == "auto" and ch_decision is not None and ch_decision.status == "quarantined":
                    raise ToolError(
                        "channel_binding_mismatch",
                        "Unbound API channel cannot be selected by automatic routing.",
                        provider=provider, reason="quarantined_channel",
                    )
                if not pbind.multiplier_confirmed:
                    raise ToolError(
                        "channel_multiplier_required",
                        "Confirm this API provider's billing multiplier in Chancery before dispatching.",
                        provider=provider, reason="channel_multiplier_required",
                        **({"cc_card_short_id": pbind.cc_card.card_short_id} if pbind.cc_card else {}),
                    )

            usage = policy_usage(db, doc, now, providers=(provider,), state_root=state_root) if (bm == "payg" and has_cash_cap) else {}
            qrep = service.read(doc, usage, (provider,), db=db).get(provider, {}) if (service is not None and bm == "subscription") else {}
            if service is not None and bm == "subscription" and provider in NATIVE_SOURCES:
                qrep = gate.native_quota(service, provider, qrep, policy=doc, db=db)

            rem_5h, rem_7d = _extract_live_window_pcts(qrep, group, now.timestamp()) if bm == "subscription" else (None, None)
            resets_7d = None
            if bm == "subscription" and qrep.get("freshness") == "fresh":
                grp_obj = next((g for g in (qrep.get("groups") or ()) if g.get("group") == group), None)
                if grp_obj:
                    for w in grp_obj.get("windows") or ():
                        if w.get("slot") == "7d" or w.get("duration_minutes") == 10080:
                            if type(w.get("resets_at")) in (int, float):
                                resets_7d = int(w["resets_at"])
                            break
            cash_7d, cash_m = _remaining_cash_bounds(usage.get(provider, {}), qrep) if (bm == "payg" and has_cash_cap) else (None, None)
            cash_windows = _remaining_cash_windows(usage.get(provider, {}), qrep) if (bm == "payg" and has_cash_cap) else None

            should_track = (
                bm == "payg"
                or rem_7d is not None
                or rem_5h is not None
                or request.selection.get("auto_routed_from") == "auto"
            )
            if not should_track:
                return {
                    "track_hold": False,
                    "provider_binding": pbind,
                    "billing_model": bm,
                    "has_cash_cap": has_cash_cap,
                    "has_channels": has_channels,
                    "channel_decision": ch_decision,
                    "channel_generation": ch_decision.generation if ch_decision is not None else 0,
                    "model": model,
                    "pricing": pricing,
                }

            units, gaps = iter_usage_evidence(db, pricing, policy=doc, providers=(provider,), since_us=since_us, until_us=now_us)
            corpus = EstimatorCorpus(units)
            slot_5h = slot_7d = None
            if bm == "subscription" and provider in NATIVE_SOURCES:
                op_intervals = _read_operation_intervals(db, doc, (provider,), since_us, now_us, catalog_path=policy.catalog_path)
                passed = read_backtest_passed_tags(db, (provider,))
                slot_idx = _slot_economics_index(
                    db, doc, pricing,
                    provider_tags={provider: tag}, op_intervals=op_intervals,
                    units=[u for u in units if u.billing_model == "subscription"],
                    gaps=[g for g in gaps if g.billing_model == "subscription"],
                    now_us=now_us, since_us=since_us, catalog_path=policy.catalog_path, passed_tags=passed,
                )
                slot_5h = slot_idx.get((provider, tag, group, "5h"))
                slot_7d = slot_idx.get((provider, tag, group, "7d"))

        pause_pct = doc.quota_alert.pause_remaining_percent
        est = corpus.estimate(
            provider=provider, subscription_tag=tag, model=model, effort=effort,
            task_tier=task_tier, op_kind=request.key.kind, estimated_context_tokens=est_ctx,
            slot_5h=slot_5h, slot_7d=slot_7d,
            remaining_5h_pp=rem_5h, remaining_7d_pp=rem_7d,
            pause_remaining_percent=pause_pct,
            remaining_cash_7d_usd=cash_7d, remaining_cash_month_usd=cash_m,
            remaining_cash_windows=cash_windows,
            billing_model=bm, channel_decision=ch_decision, pricing=pricing, policy=doc,
            now_us=now_us, catalog_path=policy.catalog_path,
        )
        tz_name = budget.timezone if budget is not None else "UTC"
        try:
            local_dt = now.astimezone(ZoneInfo(tz_name or "UTC"))
        except Exception:
            local_dt = now
        prep_tier = pricing._time_tier(now, []) if provider == "dsh" else None
        return {
            "track_hold": True,
            "provider_binding": pbind,
            "billing_model": bm,
            "has_cash_cap": has_cash_cap,
            "has_channels": has_channels,
            "channel_decision": ch_decision,
            "channel_generation": ch_decision.generation if ch_decision is not None else 0,
            "model": model,
            "pricing": pricing,
            "prepared_time_tier": prep_tier,
            "prepared_month_key": (local_dt.year, local_dt.month),
            "group": group,
            "now_us": now_us,
            "usd": est.p90_usd,
            "official_p90_usd": est.p90_usd,
            "cash_p90_cny": est.cash_p90_cny,
            "cash_p90_usd": est.cash_p90_usd if est.cash_p90_usd is not None else est.p90_usd,
            "pp_5h": est.conservative_5h_pp or Decimal(0),
            "pp_7d": est.conservative_7d_pp or Decimal(0),
            "rem_5h": rem_5h,
            "rem_7d": rem_7d,
            "resets_7d": resets_7d,
            "cash_7d": cash_7d,
            "cash_month": cash_m,
            "pause_pct": pause_pct,
            "tz_name": budget.timezone if budget is not None else None,
        }

    def _reserve_operation(self, policy, request, *, previous=None, warm_selection=None):
        from dataclasses import replace as _replace
        from decimal import Decimal
        from zoneinfo import ZoneInfo
        from chancery.common import utc_microseconds

        class _RetryAdmission(Exception):
            pass

        provider, caller = request.key.provider, request.caller
        if execution_disabled(policy.document, provider):
            with self.state.read() as db:
                raise capacity_refusal(self.state, db, policy, provider, caller)

        service = self.settings.get("quota_service")
        state_root = getattr(self.state, "root", None)
        base_request = request

        for attempt in range(3):
            request = base_request
            hold_plan = self._prepare_soft_hold(policy, request)
            try:
                with self.admission_write() as tx:
                    try:
                        if previous is not None:
                            current = select_operation(tx._db, request.task_id)
                            if ds.saved_plan(current) != previous:
                                raise ToolError("delegation_context_changed", "Recheck the current delegation before continuing.",
                                                task_id=request.task_id)
                        prep_pbind = hold_plan["provider_binding"]
                        # Refresh a matching native selection's plan, but leave a different
                        # tag intact for the live identity drift check below.
                        refresh_native = (prep_pbind.account_fp and prep_pbind.subscription_tag
                                          and request.selection.get("subscription_tag") == prep_pbind.subscription_tag)
                        if hold_plan["billing_model"] == "subscription" and (
                            "subscription_tag" not in request.selection or refresh_native
                        ):
                            from chancery.agents.subscription_tags import dispatch_tag_stamp, read_registry, resolve_dispatch_tag

                            if prep_pbind.subscription_tag:
                                stamp = dispatch_tag_stamp(
                                    read_registry(tx._db, provider), policy.document,
                                    prep_pbind.subscription_tag, prep_pbind.account_fp,
                                )
                            else:
                                stamp = resolve_dispatch_tag(
                                    tx._db, policy.document, provider, route_id=request.selection.get("route_id"),
                                )
                            request = _replace(request, selection={**request.selection, **stamp})
                        tag = request.selection.get("subscription_tag") or f"{provider}-default"

                        # Atomic cross-provider replay check inside BEGIN IMMEDIATE for provider="auto"
                        # so two concurrent auto dispatches with the same request_key can never admit on two providers!
                        if request.selection.get("auto_routed_from") == "auto" and request.key.kind == "dispatch":
                            auto_rows = tx._db.execute(
                                "SELECT id, provider, selection, prompt, context FROM operation WHERE kind='dispatch' AND request_key=?",
                                (request.key.request_key,),
                            ).fetchall()
                            for row in auto_rows:
                                sel = load_json(row["selection"]) if row["selection"] else {}
                                if sel.get("auto_routed_from") != "auto":
                                    continue
                                if row["provider"] == provider:
                                    return self.admission_store.reserve(request, tx=tx)
                                other_key = AdmissionKey(row["provider"], "dispatch", request.key.request_key, request.key.fingerprint, 2)
                                try:
                                    other_replay = self.admission_store.replay(other_key, db=tx._db)
                                except AdmissionConflict as exc:
                                    raise ToolError(
                                        "request_key_conflict",
                                        "Request key already used for a different auto-routed dispatch.",
                                        request_key=request.key.request_key,
                                    ) from exc
                                if other_replay is not None:
                                    _same_payload(
                                        {"prompt": row["prompt"], "context": row["context"]},
                                        {"prompt": request.prompt, "context": request.context},
                                        "Admission key already refers to a different prompt or context",
                                    )
                                    if request.audit is not None:
                                        tx._admission_audit(request.audit, other_replay.ref)
                                    return other_replay

                        # Same-provider replay MUST bypass fresh overcommit checks without skipping
                        # AdmissionStore's payload verification or admission audit!
                        existing_replay = self.admission_store.replay(request.key, task_id=request.task_id, db=tx._db)
                        if existing_replay is not None:
                            return self.admission_store.reserve(request, tx=tx)

                        tx_now = service.utc_clock() if service is not None else datetime.now(UTC)
                        tx_now_us = utc_microseconds(tx_now)

                        # Atomically re-verify live ProviderBinding under BEGIN IMMEDIATE so a mid-admission
                        # CC Switch flip or native mode change can never admit under stale billing terms!
                        from chancery.agents import provider_bindings

                        live_snap = provider_bindings.probe_live_cc_switch(tx._db, force_refresh=True)
                        live_pbind = provider_bindings.resolve_provider_binding(
                            tx._db, policy.document, provider,
                            route_id=request.selection.get("route_id"),
                            cc_snapshot=live_snap,
                            env=self.settings.get("env"),
                            pricing=hold_plan["pricing"],
                        )
                        if warm_selection is not None:
                            _verify_warm_binding(warm_selection, live_pbind, request.task_id)
                        prepared = provider_bindings.build_operation_billing_stamp(prep_pbind)
                        drift = provider_bindings.verify_binding_identity(prepared, live_pbind)
                        if drift:
                            code, reason = drift
                            raise ToolError(code, "Billing identity changed during admission.",
                                            provider=provider, reason=reason)

                        if live_pbind.billing_model == "subscription":
                            tag = live_pbind.subscription_tag or tag
                            if tag != request.selection.get("subscription_tag"):
                                raise ToolError("channel_binding_mismatch", "Subscription changed during admission.",
                                                provider=provider, reason="subscription_tag_changed")
                            if live_pbind.account_fp:
                                request = _replace(request, selection={
                                    **request.selection, "account_fingerprint": live_pbind.account_fp,
                                })
                        durable = provider_bindings.sync_binding_state(
                            tx, provider, live_pbind, observed_us=tx_now_us,
                        )

                        if hold_plan["billing_model"] == "payg":
                            from chancery.agents import api_channels
                            from chancery.usage import cash_reservations
                            from chancery.usage.budget import policy_usage

                            cur_reg = api_channels.read_channel_registry(tx._db, provider)
                            live_ch = live_pbind.channel_decision
                            prep_ch = hold_plan["channel_decision"]
                            ch_drifted = (
                                cur_reg.generation != hold_plan["channel_generation"]
                                or (prep_ch is not None and live_ch is not None and (
                                    live_ch.tag != prep_ch.tag
                                    or live_ch.status != prep_ch.status
                                    or live_ch.binding_fingerprint != prep_ch.binding_fingerprint
                                    or live_ch.tariff_digest != prep_ch.tariff_digest
                                    or live_ch.consent_at != prep_ch.consent_at
                                ))
                            )
                            tz_name = hold_plan["tz_name"] or "UTC"
                            try:
                                tx_local = tx_now.astimezone(ZoneInfo(tz_name))
                            except Exception:
                                tx_local = tx_now
                            tx_tier = hold_plan["pricing"]._time_tier(tx_now, []) if provider == "dsh" else None
                            boundary_drifted = (
                                (tx_local.year, tx_local.month) != hold_plan["prepared_month_key"]
                                or (provider == "dsh" and tx_tier != hold_plan["prepared_time_tier"])
                            )
                            if ch_drifted or boundary_drifted:
                                if attempt < 2:
                                    raise _RetryAdmission()
                                if ch_drifted:
                                    raise ToolError(
                                        "channel_binding_mismatch",
                                        "API channel or tariff changed repeatedly during admission; retry.",
                                        provider=provider,
                                    )
                                raise ToolError(
                                    "conflict",
                                    "Billing window boundary changed repeatedly during admission; retry.",
                                    provider=provider,
                                )

                            ch_decision = hold_plan["channel_decision"]
                            billing_stamp = provider_bindings.build_operation_billing_stamp(
                                live_pbind, binding_generation=durable.binding_generation,
                                api_channel_tag=ch_decision.tag if ch_decision is not None else None,
                            )
                            new_sel = {**request.selection, "billing": billing_stamp}
                            if ch_decision is not None and (hold_plan["has_channels"] or ch_decision.status != "unconfigured"):
                                ch_cfg = policy.document.api_channels.get(provider)
                                profile = ch_cfg.profiles.get(ch_decision.tag) if ch_cfg is not None else None
                                api_channels.ensure_tariff_and_price_snapshots(
                                    tx, provider, profile, hold_plan["pricing"],
                                    observed_us=tx_now_us,
                                    accounting_fx=ch_decision.accounting_fx,
                                    fx_as_of=ch_decision.fx_as_of,
                                )
                                if ch_decision.status == "quarantined":
                                    api_channels.record_quarantine_hit(tx, ch_decision, now_us=tx_now_us)
                                new_sel["api_channel"] = ch_decision.to_selection_stamp(model=hold_plan["model"])
                            request = _replace(request, selection=new_sel)

                            if hold_plan["has_cash_cap"]:
                                # Atomically enforce ALL configured windows (24h, 7d, month) in native currency
                                # at fresh lock-held clock tx_now using executor-scoped probe/cash-<provider>!
                                live_usage = policy_usage(
                                    tx._db, policy.document, tx_now, providers=(provider,), state_root=state_root,
                                )
                                live_windows = ((live_usage.get(provider) or {}).get("cost_budget") or {}).get("windows") or {}
                                live_exp = cash_reservations.summarize_cash_exposure(
                                    tx._db, provider, currency="CNY", pricing=hold_plan["pricing"], policy=policy.document,
                                )
                                if live_exp.capacity_saturated:
                                    raise ToolError(
                                        "budget_exhausted",
                                        "In-flight cash reservation limit reached; wait for active tasks to settle.",
                                        provider=provider, reason="cash_journal_full",
                                    )
                                for slot in policy.document.budget[provider].cash_limits():
                                    w = live_windows.get(slot)
                                    if (not isinstance(w, dict) or w.get("state") in (None, "unknown")
                                            or w.get("coverage") in ("conflict", "uncovered_active")):
                                        raise ToolError("budget_unknown", "Cash budget coverage is incomplete.",
                                                        provider=provider, window=slot)
                                    if w.get("cash_capacity_saturated"):
                                        raise ToolError("budget_exhausted", "Cash reservation journal is full.",
                                                        provider=provider, window=slot, reason="cash_journal_full")
                                    ccy = w.get("budget_currency") or "USD"
                                    if w.get("state") == "exhausted":
                                        raise ToolError(
                                            "budget_exhausted",
                                            f"Configured {slot} cash budget is exhausted.",
                                            provider=provider, window=slot, budget_currency=ccy,
                                        )
                                    avail_raw = w.get("available_amount")
                                    if avail_raw is None:
                                        avail_raw = w.get("remaining_upper_bound_usd")
                                    if avail_raw is None:
                                        raise ToolError("budget_unknown", "Cash availability is unknown.",
                                                        provider=provider, window=slot)
                                    avail = max(Decimal(0), Decimal(str(avail_raw)))
                                    req_amt = (
                                        hold_plan["cash_p90_cny"]
                                        if ccy == "CNY" and hold_plan["cash_p90_cny"] is not None
                                        else hold_plan["cash_p90_usd"]
                                    )
                                    if req_amt is not None and req_amt > avail:
                                        raise ToolError(
                                            "budget_exhausted",
                                            f"Concurrent reservation would exceed the configured {slot} cash budget.",
                                            provider=provider, window=slot, budget_currency=ccy,
                                        )
                        elif hold_plan["billing_model"] == "subscription":
                            billing_stamp = provider_bindings.build_operation_billing_stamp(
                                live_pbind, subscription_tag=tag, account_fp=live_pbind.account_fp,
                                binding_generation=durable.binding_generation,
                            )
                            request = _replace(request, selection={**request.selection, "billing": billing_stamp})
                            if hold_plan["track_hold"]:
                                from chancery.usage import reservations

                                journal = reservations.read_journal(tx._db, provider, tag)
                                exposure = reservations.summarize_exposure(
                                    journal, group=hold_plan["group"], now_us=tx_now_us,
                                )
                                auto_or_calibrated = (
                                    request.selection.get("auto_routed_from") == "auto"
                                    or hold_plan["pp_5h"] > 0
                                    or hold_plan["pp_7d"] > 0
                                )
                                if exposure.overflow_locked and auto_or_calibrated:
                                    raise ToolError(
                                        "quota_exhausted",
                                        "Reservation journal overflow lock active until in-flight exposure settles.",
                                        provider=provider,
                                    )
                                if (hold_plan["pp_5h"] > 0 and hold_plan["rem_5h"] is not None
                                        and hold_plan["rem_5h"] - float(exposure.total_5h_pp + hold_plan["pp_5h"]) <= hold_plan["pause_pct"]):
                                    raise ToolError(
                                        "quota_exhausted",
                                        "Concurrent reservation would breach the 5h pause threshold.",
                                        provider=provider,
                                    )
                                if (hold_plan["pp_7d"] > 0 and hold_plan["rem_7d"] is not None
                                        and hold_plan["rem_7d"] - float(exposure.total_7d_pp + hold_plan["pp_7d"]) <= hold_plan["pause_pct"]):
                                    raise ToolError(
                                        "quota_exhausted",
                                        "Concurrent reservation would breach the 7d pause threshold.",
                                        provider=provider,
                                    )

                        reservation = self.admission_store.reserve(request, tx=tx)
                        if not reservation.replayed and hold_plan["track_hold"]:
                            op_row = tx._db.execute(
                                "SELECT id FROM operation WHERE operation_id=?", (reservation.ref.operation_id,),
                            ).fetchone()
                            op_pk = int(op_row[0]) if op_row is not None else None
                            if hold_plan["billing_model"] == "payg" and hold_plan["has_cash_cap"]:
                                from chancery.usage import cash_reservations

                                ch_decision = hold_plan["channel_decision"]
                                ok, err_reason = cash_reservations.reserve_cash_hold(
                                    tx, provider, reservation.ref.operation_id,
                                    op_pk=op_pk,
                                    channel_tag=ch_decision.tag if ch_decision is not None else f"{provider}-legacy",
                                    pricing_mode=ch_decision.pricing_mode if ch_decision is not None else None,
                                    official_p90_usd=hold_plan["official_p90_usd"],
                                    cash_p90_cny=hold_plan["cash_p90_cny"],
                                    cash_p90_usd=hold_plan["cash_p90_usd"],
                                    now_us=tx_now_us,
                                )
                                if not ok:
                                    # Roll back the entire SQLite transaction (including operation & capacity)!
                                    raise ToolError(
                                        "budget_exhausted",
                                        "In-flight cash reservation journal is full; wait for active tasks to settle.",
                                        provider=provider, reason=err_reason or "cash_journal_full",
                                    )
                            elif hold_plan["billing_model"] == "subscription":
                                from chancery.usage import reservations

                                reservations.reserve_soft_hold(
                                    tx, provider, tag, reservation.ref.operation_id,
                                    op_pk=op_pk,
                                    request_key=request.key.request_key,
                                    group=hold_plan["group"],
                                    usd=hold_plan["usd"],
                                    pp_5h=hold_plan["pp_5h"],
                                    pp_7d=hold_plan["pp_7d"],
                                    now_us=tx_now_us,
                                )
                                if hold_plan["rem_7d"] is not None:
                                    reservations.ensure_daily_cut(
                                        tx, provider, tag,
                                        group=hold_plan["group"],
                                        remaining_7d_pp=hold_plan["rem_7d"],
                                        resets_at=hold_plan["resets_7d"],
                                        now_us=tx_now_us,
                                        tz_name=hold_plan["tz_name"],
                                        reserve_cushion_pp=max(5.0, hold_plan["pause_pct"]),
                                    )
                        return reservation
                    except ModeBError as exc:
                        if exc.code != "capacity_reached":
                            raise
                        raise capacity_refusal(self.state, tx._db, policy, provider, caller, stored=exc.capacity) from exc
            except _RetryAdmission:
                continue
        raise ToolError("conflict", "Channel or billing boundary changed repeatedly during admission; retry.", provider=provider)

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

    def _read_access(self, db, row, snapshots=None):
        """Report revocation without contacting or launching the saved provider."""
        selection = load_json(row["selection"])
        selected = selection.get("settings", {}).get("resolved", {})
        provider = row["provider"]
        try:
            if snapshots is None:
                snapshots = {}
            if "policy" not in snapshots:
                snapshots["policy"] = load_policy_snapshot(self.state.root, db)
            snapshot = snapshots["policy"]
            binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
            check_saved_selection(snapshot.document, provider, binding, selected, _permission(provider, selected),
                                  origin_route_id=selection.get("route_id"))
        except ToolError as exc:
            return {"state": "unavailable", "reason": exc.details.get("reason", exc.code)}
        binary = self.settings.get(f"{provider}_binary")
        if binary and os.path.isabs(binary) and not os.path.isfile(binary):
            return {"state": "unavailable", "reason": "program_missing"}
        return None

    @contextmanager
    def native_access(self, ref, selected, *, read_only=False, closing=False):
        """Revalidate saved route permissions at launch and before native I/O."""
        with self._policy() as policy:
            with self.state.read() as db:
                row = select_operation(db, ref.task_id, operation_id=ref.operation_id)
                original_read = read_only and self._recoverable_codex_answer(row)
                if (not row["is_current"] and not original_read) or (not closing and load_json(row["head"]).get("closed")):
                    raise ToolError("task_closed", "The original task no longer accepts native actions")
                route = load_json(row["selection"]).get("route_id")
            binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
            check_saved_selection(policy.document, ref.provider, binding, selected, _permission(ref.provider, selected),
                                  origin_route_id=route)
            yield

    def check_effective(self, provider, selected, configuration=None, *, delegation=None):
        with self._policy() as policy:
            binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
            if configuration is not None and isinstance(selected, _GatedSettings):
                observed = {"model": configuration.get("effective_model"),
                            "reasoning_effort": configuration.get("effective_reasoning_effort")}
                plan = {"capability": selected.intent, "resolved": selected}
                if mismatch := gate.readback(plan, observed, policy.document.capabilities, provider,
                                             override_path=policy.catalog_path):
                    raise ToolError("native_selection_mismatch", "Native model or effort differs.", **mismatch)
            if delegation:
                family = provider if delegation["same_family"] else "unknown"
                origin = self.check_delegation(CallerIdentity(family, "admission"), provider, policy.document)
                if origin:
                    actual = (configuration or {}).get("effective_model")
                    check_target_origin(provider, origin, subject(provider, binding.route_id, actual,
                                                                  level="native_confirmed",
                                                                  override_path=policy.catalog_path))
            check_saved_selection(policy.document, provider, binding, selected, _permission(provider, selected))
            if configuration is not None:
                check_delegation(policy.document, provider, configuration.get("effective_model"),
                                 configuration.get("effective_reasoning_effort"), selected.get("service_tier"))

    def _receipt(self, reservation, audit=None):
        # Reservation and its original operation/turn are read under one snapshot.
        with self.state.read() as db:
            row = select_operation(db, reservation.ref.task_id, operation_id=reservation.ref.operation_id)
            head = self.modeb_projection.head(db, row)
        policy_revision = load_json(row["selection"]).get("policy_revision", reservation.receipt.get("policy_revision"))
        policy = ({"policy_revision": policy_revision} if policy_revision is not None else
                  {"policy_revision": None, "policy_revision_reason": "missing_legacy_evidence"})
        ref = ref_for(row)
        self._bind_audit(audit, ref)
        return {**reservation.receipt, **head, **policy, "replayed": reservation.replayed,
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
            with self.admission_write(task=ref.task_id) as tx:
                if audit is not None and before_followup:
                    # Reserving the followup will bind its invocation to a new operation.
                    if not isinstance(audit, AuditCall):
                        audit.audit_effect(tx, ref, tool="claim_owner", stage="followup_owner")
                elif audit is not None:
                    self.action_audit(tx, audit, ref)
                owner = tx.claim_owner(ref.task_id, row["owner_epoch"], lease=lease)
            controller = _RouteController(self, ref, workspace, lease, claim, owner, original=original)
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

    def _replay_auto(self, request_key, auto_fp, *, db=None):
        """Find any prior provider='auto' dispatch sharing request_key across all providers."""
        if db is None:
            with self.state.read() as snap_db:
                return self._replay_auto(request_key, auto_fp, db=snap_db)
        rows = db.execute(
            "SELECT provider, selection FROM operation WHERE kind='dispatch' AND request_key=?",
            (request_key,),
        ).fetchall()
        for row in rows:
            sel = load_json(row["selection"]) if row["selection"] else {}
            if sel.get("auto_routed_from") != "auto":
                continue
            replay_key = AdmissionKey(row["provider"], "dispatch", request_key, auto_fp, 2)
            try:
                if replay := self.admission_store.replay(replay_key, db=db):
                    return replay, row["provider"], sel.get("spillover_rationale")
            except AdmissionConflict as exc:
                raise ToolError("request_key_conflict",
                                "Request key already used for a different auto-routed dispatch.",
                                request_key=request_key) from exc
        return None

    def _resolve_auto_provider(self, policy, identity, caller, workspace, *, model, reasoning_effort,
                               progress, intent):
        """Select the top eligible provider using Layer 1 (ADR-0004) -> Layer 2 (hard stop-loss) -> Layer 3 (unified budget-headroom ranking)."""
        from chancery.policy.selection import check_provider_route
        from chancery.usage.budget import policy_usage
        from chancery.usage.economics_cli import evaluate_pacing_and_ranking
        from chancery.usage.pricing import Pricing

        doc = policy.document
        binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
        request = gate.request_for(self, identity, intent) if (intent or doc.capabilities) else gate.SelectionRequest()
        if (doc.capabilities is not None
                and request.task_tier is not None
                and request.task_tier not in doc.capabilities.tiers):
            raise ToolError(
                "unknown_task_tier",
                f"Unknown task tier: {request.task_tier}",
                requested_tier=request.task_tier,
            )
        selections_by_key: dict[tuple[str, str | None, str | None], dict] = {}
        explicit_candidates: list[tuple[str, str | None, str | None, str | None]] = []
        valid_providers: list[str] = []

        _SKIPPABLE_ROUTE_ERRORS = frozenset({
            "provider_denied", "route_not_configured", "route_mismatch", "policy_restricted",
            "execution_disabled", "model_denied", "same_provider_delegation", "same_family",
            "capability_blocked", "hard_ban", "unsupported_provider", "provider_unavailable",
            "delegation_denied", "model_not_allowed", "combination_denied", "qualified_pool_exhausted",
        })
        for prov in EXECUTOR_PROVIDERS:
            if prov not in doc.permissions or execution_disabled(doc, prov):
                continue
            try:
                origin = self.check_delegation(identity, prov, doc)
                check_provider_route(doc, prov, binding)
                sel = self._selection(
                    policy, prov, model=model, reasoning_effort=reasoning_effort,
                    workspace=workspace, permissions=None, progress=progress,
                    caller_origin=origin, identity=identity, intent=intent,
                )
            except ToolError as exc:
                if exc.code in ("unknown_task_tier", "invalid_params", "author_origin_required"):
                    raise
                if exc.code in _SKIPPABLE_ROUTE_ERRORS or exc.details.get("provider") == prov:
                    continue
                raise
            resolved = (sel.get("settings") or {}).get("resolved") or {}
            m, e = resolved.get("model"), resolved.get("reasoning_effort")
            valid_providers.append(prov)
            selections_by_key[(prov, m, e)] = sel
            explicit_candidates.append((prov, m, e, None))

        if not valid_providers:
            raise ToolError(
                "qualified_pool_exhausted",
                "No permitted, launchable provider satisfies capability constraints.",
                requested_tier=intent.get("task_tier"),
                candidates=[],
            )

        service = self.settings.get("quota_service")
        now = service.utc_clock() if service is not None else datetime.now(UTC)
        state_root = getattr(self.state, "root", None)
        pricing = (
            Pricing.for_state_root(state_root, preferences=doc.pricing)
            if state_root is not None else Pricing(preferences=doc.pricing)
        )
        with self.state.read() as db:
            # Respect active concurrency caps so auto routing skips saturated providers instead of failing!
            cap_blocked: dict[str, str] = {}
            cap_view = policy_capacity(self.state, db, doc, caller)
            cap_snapshot = cap_view.view(valid_providers) if doc.concurrency is not None else cap_view.totals
            if cap_snapshot.get("available") == 0:
                for p in valid_providers:
                    cap_blocked[p] = "capacity_reached"
            else:
                for p in valid_providers:
                    pool_info = (cap_snapshot.get("providers") or {}).get(p)
                    if pool_info is not None and not pool_info.get("eligible_now", True):
                        cap_blocked[p] = "capacity_reached"

            usage = policy_usage(db, doc, now, providers=valid_providers, state_root=state_root)
            q_reports = service.read(doc, usage, valid_providers, db=db) if service is not None else {}
            if service is not None:
                q_reports = {
                    p: gate.native_quota(service, p, q_reports.get(p, {}), policy=doc, db=db)
                    for p in valid_providers
                }
            res = evaluate_pacing_and_ranking(
                db, doc, pricing, q_reports, usage,
                providers=valid_providers, now=now, binding=binding,
                request=request, catalog_path=policy.catalog_path,
                blocked=cap_blocked,
                explicit_candidates=[(p, m, e, cap_blocked.get(p) or blk) for p, m, e, blk in explicit_candidates],
                for_auto=True,
            )

        ranked_objs = res["ranked_objects"]
        winner = next((item for item in ranked_objs if item.eligible), None)
        if winner is None:
            blocked_summary = [
                {
                    "provider": item.candidate.provider,
                    "model": item.candidate.model,
                    "effort": item.candidate.effort,
                    "blocker": item.blocker,
                }
                for item in ranked_objs
            ]
            raise ToolError(
                "qualified_pool_exhausted",
                "No eligible provider satisfies capability and budget constraints.",
                requested_tier=intent.get("task_tier"),
                candidates=blocked_summary,
            )

        chosen_prov = winner.candidate.provider
        chosen_sel = (
            selections_by_key.get((chosen_prov, winner.candidate.model, winner.candidate.effort))
            or next(sel for (p, _, _), sel in selections_by_key.items() if p == chosen_prov)
        )
        chosen_sel = {
            **chosen_sel,
            "auto_routed_from": "auto",
            "spillover_rationale": winner.rationale,
        }
        return chosen_prov, chosen_sel

    def dispatch(self, audit, provider, workspace, instruction, request_key, context="", model=None, constraints="",
                 reasoning_effort=None, permissions=None, label=None, progress_interval_seconds=None,
                 nested_delegation=None, delegation_options=None, keep_visible=False, **intent):
        auto_mode = provider == "auto"
        if not auto_mode and provider not in EXECUTOR_PROVIDERS:
            raise ToolError("invalid_params", "Unknown Mode B Provider", provider=provider)
        identity = self._identity(audit).with_origin(intent.get("caller_model_origin"))
        if auto_mode:
            if constraints:
                raise ToolError("unsupported_provider", "constraints are available for dsh.",
                                provider="auto", field="constraints")
            if permissions is not None:
                raise ToolError("unsupported_provider",
                                "Omit provider-specific permissions when provider='auto'; policy defaults apply.",
                                provider="auto", field="permissions")
            if type(keep_visible) is not bool or keep_visible:
                raise ToolError("invalid_params", "keep_visible is a Codex boolean option", field="keep_visible")
            normalized = normalize_workspace(workspace)
            auto_fp = fingerprint({
                "provider": "auto", "workspace": normalized, "instruction": instruction,
                "context": context, "model": model, "reasoning_effort": reasoning_effort,
                "label": label, "progress_interval_seconds": progress_interval_seconds,
                "nested_delegation": nested_delegation, "delegation_options": delegation_options,
                "delegation_context": (self.delegation_context.to_dict()
                                       if hasattr(self.delegation_context, "to_dict")
                                       else str(self.delegation_context)),
                "intent": intent,
            })
            intent.pop("caller_model_origin", None)
            if found := self._replay_auto(request_key, auto_fp):
                replay, replay_prov, replay_rat = found
                policy_snapshot(self.state)
                reply = self._receipt(replay, audit)
                reply["auto_routed_provider"] = replay_prov
                reply["spillover_rationale"] = replay_rat
                return reply
            try:
                path = Path(normalized).resolve(strict=True)
                usable = path.is_dir()
            except (OSError, RuntimeError, ValueError):
                usable = False
            if not usable:
                raise ToolError("invalid_params", "Workspace must be an existing directory",
                                field="workspace", reason="workspace_not_found_or_not_directory")
            workspace = str(path)
            caller = self.caller_for(audit)
            with self._policy(new_operation=True) as policy:
                if found := self._replay_auto(request_key, auto_fp):
                    replay, replay_prov, replay_rat = found
                    reply = self._receipt(replay, audit)
                    reply["auto_routed_provider"] = replay_prov
                    reply["spillover_rationale"] = replay_rat
                    return reply
                provider, selection = self._resolve_auto_provider(
                    policy, identity, caller, workspace, model=model, reasoning_effort=reasoning_effort,
                    progress=progress_interval_seconds, intent=intent,
                )
                same = identity.family == provider
                if provider == "grok":
                    nested_delegation = nested_delegation or "deny"
                    delegation_options = {"native_subagent": "deny", **(delegation_options or {})}
                nested_key = nested_delegation or ("deny" if same else None)
                key = AdmissionKey(provider, "dispatch", request_key, auto_fp, 2)
                if label is not None:
                    selection["label"] = label
                receipt = {"status": "accepted", **({"label": label} if label is not None else {})}
                delegation = ds.new_delegation(self.delegation_context, same, policy.document.same_family.max_depth,
                                               nested_delegation, workspace, selection["settings"]["resolved"],
                                               delegation_options, provider=provider)
                startup = {"label": label, "settings": {"nested_delegation": nested_key or "allow",
                                                         "delegation": delegation}}
                if provider == "codex":
                    startup["settings"]["keep_visible"] = False
                plan = selection["settings"]["resolved"]
                with gate.admission_errors(policy.document, intent, provider, plan.get("model"), plan.get("reasoning_effort")):
                    reservation = self._reserve_operation(policy, ReserveRequest(
                        key, workspace, self.settings.get("project_key") or workspace, instruction,
                        context=context, limits=capacity_limits(policy.document), caller=caller,
                        selection=selection, startup=startup, receipt=receipt, audit=self._audit(audit),
                        delegation=delegation,
                    ))
            if not reservation.replayed:
                controller = None
                try:
                    prompt = instruction if provider == "codex" else compose_prompt(provider, instruction, context, "")
                    controller = self._new_owner(reservation.ref, workspace)
                    controller.delegation = delegation
                    controller.nested_delegation = nested_key or "allow"
                    controller.post(lambda: identity.start_turn(
                        controller.begin, reservation.ref, prompt, context, selection, audit))
                except Exception:
                    if controller is not None:
                        controller.stop()
                        controller.join_after_stop(5)
                    with self.state.write(task=reservation.ref) as tx:
                        call = self.action_audit(tx, audit, reservation.ref)
                        tx.fail_unarmed_prompt(reservation.ref, "controller_start_failed", invocation_id=call)
                    raise
            reply = self._receipt(reservation, audit)
            actual_provider = reservation.ref.provider
            reply["auto_routed_provider"] = actual_provider
            if reservation.replayed and actual_provider != provider:
                with self.state.read() as db:
                    op_sel_row = db.execute(
                        "SELECT selection FROM operation WHERE operation_id=?", (reservation.ref.operation_id,),
                    ).fetchone()
                    actual_sel = load_json(op_sel_row["selection"]) if (op_sel_row and op_sel_row["selection"]) else {}
                reply["spillover_rationale"] = actual_sel.get("spillover_rationale")
            else:
                reply["spillover_rationale"] = selection.get("spillover_rationale")
            return reply

        self.check_delegation(identity, provider)
        same = identity.family == provider
        if provider == "grok":
            nested_delegation = nested_delegation or "deny"
            delegation_options = {"native_subagent": "deny", **(delegation_options or {})}
        nested_key = nested_delegation or ("deny" if same else None)
        key, normalized, _ = _dispatch_key(provider, workspace, instruction, request_key, context, model, constraints,
                                           reasoning_effort, permissions, label, progress_interval_seconds, nested_key, intent)
        if type(keep_visible) is not bool or keep_visible and provider != "codex":
            raise ToolError("invalid_params", "keep_visible is a Codex boolean option", field="keep_visible")
        if keep_visible:
            from dataclasses import replace

            key = replace(key, fingerprint=fingerprint([key.fingerprint, "keep_visible"]), legacy_fingerprint=None)
        key = ds.dispatch_key(key, delegation_options, self.delegation_context)
        intent.pop("caller_model_origin", None)
        if replay := self.admission_store.replay(key):
            policy_snapshot(self.state)
            return self._receipt(replay, audit)
        try:
            path = Path(normalized).resolve(strict=True)
            usable = path.is_dir()
        except (OSError, RuntimeError, ValueError):
            usable = False
        if not usable:
            raise ToolError("invalid_params", "Workspace must be an existing directory",
                            field="workspace", reason="workspace_not_found_or_not_directory")
        workspace = str(path)
        if provider == "agy" and (lookup := self.settings.get("agy_catalog_lookup")) and (route := self._route(provider)):
            with self._policy(new_operation=True) as preview:
                policy = preview.document
                self.check_delegation(identity, provider, policy)
            if model is not None or getattr(policy.defaults.get(provider), "model", None) is not None:
                binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
                resolve_permissions(policy, provider, binding, permissions)
                check_provider_delegation(policy, provider)
                lookup(route, query=True)
        caller = self.caller_for(audit)
        with self._dispatch_policy(key) as (policy, replay):
            if replay is not None:
                return self._receipt(replay, audit)
            origin = self.check_delegation(identity, provider, policy.document)
            with gate.admission_errors(policy.document, intent, provider, model, reasoning_effort):
                selection = self._selection(policy, provider, model=model, reasoning_effort=reasoning_effort,
                                            workspace=workspace, permissions=permissions, progress=progress_interval_seconds,
                                            caller_origin=origin, identity=identity, intent=intent)
            if label is not None:
                selection["label"] = label
            receipt = {"status": "accepted", **({"label": label} if label is not None else {})}
            delegation = ds.new_delegation(self.delegation_context, same, policy.document.same_family.max_depth,
                                           nested_delegation, workspace, selection["settings"]["resolved"],
                                           delegation_options, provider=provider)
            startup = {"label": label, "settings": {"nested_delegation": nested_key or "allow",
                                                     "delegation": delegation}}
            if provider == "codex":
                startup["settings"]["keep_visible"] = keep_visible
            plan = selection["settings"]["resolved"]
            with gate.admission_errors(policy.document, intent, provider, plan.get("model"), plan.get("reasoning_effort")):
                reservation = self._reserve_operation(policy, ReserveRequest(
                    key, workspace, self.settings.get("project_key") or workspace, instruction,
                    context=context, limits=capacity_limits(policy.document), caller=caller,
                    selection=selection, startup=startup, receipt=receipt, audit=self._audit(audit), delegation=delegation,
                ))
        if not reservation.replayed:
            controller = None
            try:
                prompt = instruction if provider == "codex" else compose_prompt(provider, instruction, context, constraints)
                controller = self._new_owner(reservation.ref, workspace)
                controller.delegation = delegation
                controller.nested_delegation = nested_key or "allow"
                controller.post(lambda: identity.start_turn(
                    controller.begin, reservation.ref, prompt, context, selection, audit))
            except Exception:
                if controller is not None:
                    controller.stop()
                    controller.join_after_stop(5)
                with self.state.write(task=reservation.ref) as tx:
                    call = self.action_audit(tx, audit, reservation.ref)
                    tx.fail_unarmed_prompt(reservation.ref, "controller_start_failed", invocation_id=call)
                raise
        reply = self._receipt(reservation, audit)
        if not reservation.replayed:
            # A failed advisory read cannot invalidate a committed admission.
            try:
                with self.state.read() as db:
                    neighbors = reads.workspace_in_flight(db, workspace, reservation.ref.operation_id)
            except Exception:
                neighbors = []
            if neighbors:
                reply["workspace_in_flight"] = neighbors
        return reply

    @staticmethod
    def _followup_source(db, task_id):
        current = select_operation(db, task_id)
        # A failed settings transaction with proven zero prompt bytes creates
        # no native turn. Continue only from the last bound terminal.
        if (current["kind"] == "followup" and current["turn_id"] is None and not current["active"]
                and current["release_basis"] == "not_sent" and current["prompt_phase"] == "not_sent"):
            prior = db.execute("""
                SELECT o.operation_id FROM task t JOIN operation o ON o.task=t.id JOIN turn b ON b.op=o.id
                WHERE t.task_id=? ORDER BY o.id DESC LIMIT 1
            """, (task_id,)).fetchone()
            if prior is not None:
                return select_operation(db, task_id, operation_id=prior["operation_id"])
        return current

    def followup(self, audit, task_id, instruction, request_key, model=None, reasoning_effort=None, **intent):
        identity = self._identity(audit).with_origin(intent.get("caller_model_origin"))
        with self.state.read() as db:
            current = self._followup_source(db, task_id)
            ref = ref_for(current)
        self.check_delegation(identity, ref.provider)
        with self.state.read() as db:
            key = _followup_key(ref.provider, task_id, instruction, request_key, model, reasoning_effort)
            if intent:
                from dataclasses import replace

                key = replace(key, fingerprint=fingerprint([key.fingerprint, intent]), fingerprint_version=2)
                intent.pop("caller_model_origin", None)
            replay = self.admission_store.replay(key, task_id=task_id, db=db)
        policy_snapshot(self.state)
        if replay is not None:
            return self._receipt(replay, audit)
        try:
            self._check_writer(current)
        except ToolError as exc:
            if exc.code == "operation_unsettled" and ref.provider == "codex" and ref.turn_id is not None:
                self._observe_history(current)
            raise
        self._ready_for_followup(current)
        caller = self.caller_for(audit)

        def admit(controller):
            with self.state.read() as db:
                row = self._followup_source(db, task_id)
                if replay := self.admission_store.replay(key, task_id=task_id, db=db):
                    policy_snapshot(self.state)
                    return replay
                self._ready_for_followup(row)
            with self._policy(new_operation=True) as policy:
                origin = self.check_delegation(identity, ref.provider, policy.document)
                previous = ds.saved_plan(row)
                delegation = ds.continued_delegation(row, self.delegation_context, identity.family == ref.provider,
                                                     policy.document.same_family.max_depth)
                if (ref.provider == "codex" and controller.native is not None
                        and previous.get("nested_delegation") == "allow"
                        and any(previous.get(k) != delegation[k] for k in ("delegation_depth", "nested_delegation"))):
                    raise ToolError("delegation_context_changed", "Reconnect to resume with stricter worker settings.",
                                    provider=ref.provider, task_id=task_id)
                prior = load_json(row["selection"])
                # Warm session binding & channel check BEFORE admission so any CC Switch mode/card
                # flip or API channel change fails closed without creating an incomplete operation!
                if controller.native is not None:
                    from chancery.agents import provider_bindings

                    with self.state.read() as db:
                        cur_bind = provider_bindings.resolve_provider_binding(
                            db, policy.document, ref.provider, route_id=prior.get("route_id"),
                            cc_snapshot=provider_bindings.probe_live_cc_switch(db, force_refresh=True),
                            env=self.settings.get("env"),
                        )
                    _verify_warm_binding(prior, cur_bind, task_id)
                settings = prior.get("settings", {})
                initial = prior.get("capability", settings.get("capability"))
                merged = (gate.merge_followup_capability_intent(initial, intent, policy.document.capabilities)
                          if initial is not None else intent)
                if merged.get("purpose") == "review" and merged.get("reviewed_task_id") == task_id:
                    raise ToolError("review_isolation_unavailable", "Review the authored task in a separate session.")
                inherited = settings.get("resolved", {})
                with gate.admission_errors(policy.document, merged, ref.provider, model or inherited.get("model"),
                                           reasoning_effort or inherited.get("reasoning_effort")):
                    selection = self._selection(policy, ref.provider, model=model, reasoning_effort=reasoning_effort,
                                                workspace=row["workspace"], previous=row, prior_selection=prior,
                                                caller_origin=origin, identity=identity, intent=merged,
                                                check_launch=ref.provider != "codex" or controller.native is None)
                plan = selection["settings"]["resolved"]
                with gate.admission_errors(policy.document, merged, ref.provider, plan.get("model"),
                                           plan.get("reasoning_effort")):
                    reservation = self._reserve_operation(policy, ReserveRequest(
                        key, row["workspace"], row["project_key"], instruction, task_id=task_id,
                        limits=capacity_limits(policy.document), caller=caller, selection=selection,
                        receipt={"status": "accepted"}, audit=self._audit(audit), delegation=delegation,
                    ), previous=previous, warm_selection=prior if controller.native is not None else None)
            if not reservation.replayed:
                controller.delegation = delegation
                controller.begin_after_admission(
                    lambda: identity.start_turn(controller.begin, reservation.ref, instruction, "", selection, audit))
            return reservation

        return self._receipt(self._run_on_owner(ref, current, audit, admit, before_followup=True), audit)

    def _run_on_owner(self, ref, row, audit, run, *, before_followup=False, reopen=True, original=None):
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
        if original is None and ref.turn_id is not None:
            with self.state.read() as db:
                original = native_binding(turn_record(db, ref))
        controller = self._new_owner(ref, row["workspace"], original, audit=audit, before_followup=before_followup)
        controller.nested_delegation = load_json(row["startup"]).get("settings", {}).get("nested_delegation", "allow")
        controller.delegation = ds.saved_plan(row)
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

    def _check_recovering(self, row):
        with self.state.read() as db:
            ref = ref_for(row)
            current = select_operation(db, ref.task_id, operation_id=ref.operation_id)
            if current["active"] and (recovery := self.modeb_projection.head(db, current).get("recovery")):
                raise ToolError("recovery_unavailable", "Recovery of the original operation is in progress",
                                **identity(ref), reason="recovery_in_progress", recovery=recovery)

    def _check_writer(self, row):
        if ref_for(row) in self._pending_startup and not row["active"]:
            raise ToolError("recovery_unavailable", "A startup scan is validating the original terminal",
                            **identity(ref_for(row)), accepted=False, reason="recovery_in_progress",
                            prompt_write="not_started")
        if not row["active"] or self.controller(row["task_id"]) is not None:
            return
        with self.state.read() as db:
            head = self.modeb_projection.head(db, row)
        if head.get("recovery"):
            raise ToolError("recovery_unavailable", "Recovery of the original operation is in progress",
                            **identity(ref_for(row)), reason="recovery_in_progress", recovery=head["recovery"],
                            accepted=False, prompt_write="not_started")
        if head.get("limitation") == "original_native_connection_unobservable":
            raise ToolError("owner_conflict", "Another writer owns the original native operation",
                            task_id=row["task_id"], reason="original_operation_in_flight")
        if head.get("observation_ended"):
            raise ToolError("operation_unsettled", "The original native operation has no verified terminal",
                            task_id=row["task_id"], this_call_may_have_sent=False)

    @staticmethod
    def _ready_for_followup(row):
        ds.require_attached(row)
        closed = load_json(row["head"]).get("closed")
        if closed:
            raise ToolError("recovery_unavailable", "The original task is closed", **identity(ref_for(row)),
                            reason="task_closed", task_closed=True, native_close="unconfirmed")
        if row["close_phase"] in ("attempting", "unknown", "sent", "confirmed") or closed:
            raise ToolError("conflict", "The task has a native close barrier", task_id=row["task_id"],
                            reason="task_closed", task_closed=True)
        if (row["provider"] == "dsh" and row["turn_id"] is None and not row["active"]
                and row["release_basis"] == row["prompt_phase"] == "not_sent"):
            return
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
        self._resume_process_answer(head)
        if ref_for(head) in self._pending_startup and head["prompt_terminal"]:
            head["recovery"] = {"state": "in_progress", "reason": "recovery_in_progress"}
            head["revision"] = fingerprint(head)
        self._bind_audit(audit, ref_for(head))
        return {"unchanged": True, "revision": since_revision} if since_revision == head["revision"] else head

    def _wait_live_views(self, head, *, single):
        # Local receive queues can change before their next durable publication.
        live = self.modeb_projection.live
        if live is None:
            return ()
        pending = (head,) if single else (*head["in_flight"], *head["unknown"])
        return tuple(live(ref_for(item)) for item in pending if item.get("in_flight") and "provider" in item)

    def wait(self, audit, task_id=None, tasks=None, seconds=25, since_revision=None):
        if (task_id is None) == (tasks is None):
            raise ToolError("invalid_params", "Wait requires a task or an explicit list of original references")
        measured = audit is not None and not isinstance(audit, AuditCall)
        if measured:
            audit.add_time("poll", 0)
        deadline = self.clock() + seconds
        pinned, observed = {}, {}
        if tasks is not None:
            tasks = list({tuple(sorted(ref.items())): ref for ref in tasks}.values())
        refreshed_at_deadline = False
        head = cached_version = cached_live = None
        ready = remote_unobservable = False
        while True:
            version = self._change_version()
            at = self.clock()
            final = at >= deadline or self.stopped.is_set()
            if (head is None or final or remote_unobservable or version != cached_version
                    or self._wait_live_views(head, single=task_id is not None) != cached_live):
                if task_id is not None:
                    head = self.modeb_projection.status(task_id)
                    self._resume_process_answer(head)
                    self._bind_audit(audit, ref_for(head))
                    remote_running = (head.get("limitation") == "original_native_connection_unobservable"
                                      and head.get("last_recorded_state") == "running" and head["in_flight"])
                    remote_unobservable = remote_running
                    ready = (wait_complete(head) or (head["state"] == "unknown" and not remote_running)
                             or (bool(head["pending_requests"])
                                 and head.get("pending_requests_limitation") != "native_projection_pending")
                             or since_revision is None and wait_callback_diagnostic(head)
                             or since_revision is not None and since_revision != head["revision"])
                else:
                    # Recheck durable state once at the deadline even if a
                    # remote commit did not deliver its notification yet.
                    read_deadline = at + _FINAL_WAIT_READ_SECONDS if final else deadline
                    head = self.modeb_projection.wait_snapshot(tasks, pinned, clock=self.clock,
                                                               deadline=read_deadline, observed=observed)
                    for observed_head in head["completed"]:
                        self._resume_process_answer(observed_head)
                    remote_unobservable = any(
                        item.get("limitation") == "original_native_connection_unobservable"
                        for item in head["in_flight"]
                    )
                    ready = bool(head["completed"] or head["needs_interaction"] or any(
                        item.get("reason") != "deadline_before_read" for item in head["unknown"]
                    ) or any(wait_callback_diagnostic(item) for item in head["in_flight"]))
                cached_version = version
                if not ready and not final:
                    cached_live = self._wait_live_views(head, single=task_id is not None)
            remaining = deadline - self.clock()
            stopped = self.stopped.is_set()
            if not ready and not final and (stopped or remaining <= 0):
                continue
            if stopped:
                return {**head, "wait_timed_out": False, "observation_stopped": True}
            if (task_id is not None and not ready and remaining <= 0 and not refreshed_at_deadline
                    and self._change_version() != version):
                refreshed_at_deadline = True
                continue
            if ready or remaining <= 0:
                if task_id is not None and not ready and since_revision == head["revision"]:
                    return {"unchanged": True, "revision": since_revision, "wait_timed_out": True}
                return {**head, "wait_timed_out": not ready}
            with audit.measure("poll") if measured else nullcontext():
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
        from chancery.permissions.modeb import prior_reply

        with self.state.read() as db:
            row = select_operation(db, task_id)
            ds.require_attached(row)
            if row["provider"] == "dsh":
                raise ToolError("unsupported_provider", "DSH answers permissions through its one-shot policy",
                                task_id=task_id, request_id=request_id)
            if replay := prior_reply(db, ref_for(row), request_id, args):
                self._bind_audit(audit, ref_for(row), action_id=replay["action_id"])
                return replay
            if row["terminal_kind"] is not None:
                bound = db.execute("""SELECT 1 FROM interaction i JOIN operation o ON o.id=i.op
                                      WHERE o.operation_id=? AND i.request_id=? AND i.part='request'""",
                                   (row["operation_id"], request_id)).fetchone()
                scope = identity(ref_for(row)) if bound else {"task_id": task_id}
                raise ToolError("binding_mismatch", "The original callback is no longer active",
                                request_id=request_id, **scope)
        controller = self.controller(task_id)
        if controller is None:
            self._check_recovering(row)
            if row["provider"] == "codex":
                ref = ref_for(row)
                with self.state.read() as db:
                    original = db.execute("""
                        SELECT a.action_id FROM operation o JOIN turn b ON b.op=o.id
                        JOIN interaction i ON i.op=b.op AND i.conn=b.connection_id
                        LEFT JOIN action a ON a.interaction=i.id AND a.op=o.id AND a.kind='reply'
                            AND a.phase IN ('attempting','sent','confirmed','unknown')
                        WHERE o.operation_id=? AND o.is_current=1 AND b.turn_id=? AND b.terminal_kind IS NULL
                            AND i.request_id=? AND i.part='request' AND i.state IN ('pending','open','needs_interaction')
                        ORDER BY a.id DESC LIMIT 1
                    """, (ref.operation_id, ref.turn_id, request_id)).fetchone()
                if original is not None:
                    if original["action_id"] is not None:
                        raise ToolError("action_already_recorded", "The original callback already has a reply attempt",
                                        **identity(ref), request_id=request_id, action_id=original["action_id"])
                    raise ToolError("native_writer_unavailable", "The original callback connection is unavailable",
                                    **identity(ref), request_id=request_id)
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
            raise ToolError("request_key_conflict", "Steering key already belongs to different input", request_key=request_key)
        status = steer_status(row)
        state = status["state"]
        return {**identity(ref_for(row)), "action_id": row["action_id"], "steer_id": row["action_id"],
                "request_key": request_key, **status, "replayed": replayed,
                "write_status": "not_written" if state == "not_written" else
                "unknown" if state == "send_unknown" else "written", "write_status_scope": "business_action"}

    def steer(self, audit, task_id, instruction, request_key):
        digest = fingerprint({"task_id": task_id, "instruction": instruction})
        with self.state.read() as db:
            row = select_operation(db, task_id)
            ref = ref_for(row)
            ds.require_attached(row)
            if ref.provider != "codex":
                self._bind_audit(audit, ref)
                raise ToolError("unsupported_provider", "Only Codex supports insertion into an active turn", **identity(ref))
            origin = self.check_delegation(self._identity(audit), ref.provider, task_id=task_id)
            if origin:
                check_target_origin(ref.provider, origin, self._operation_subject(row))
            saved = self.steer_receipt(db, task_id, request_key, digest, replayed=True)
            turn = turn_record(db, ref) if saved is None and ref.turn_id is not None else None
        if saved is None:
            self._bind_audit(audit, ref)
            original = load_json(row["selection"])
            chosen = original.get("settings", {}).get("resolved", {})
            binding = self.settings.get("policy_binding") or RouteBinding.from_settings(self.settings)
            with self._policy() as policy:
                resolve_permissions(policy.document, ref.provider, binding,
                                    previous=_permission(ref.provider, chosen), original_route_id=original.get("route_id"))
            if turn is None or turn["native_turn"] is None or row["terminal_kind"] is not None:
                raise ToolError("turn_not_active", "No active Codex writer is verified for this turn", **identity(ref))
            controller = self.controller(task_id)
            if controller is None:
                self._check_recovering(row)
                raise ToolError("turn_not_active", "No active Codex writer is verified for this turn")
            posted = controller.post(lambda: controller.steer(ref, request_key, digest, instruction, audit))
            try:
                saved = posted.result(timeout=_ADMISSION_WRITE_TIMEOUT)
            except TimeoutError:
                if posted.cancel():
                    raise ToolError("audit_unavailable", "Steering expired in the queue. Retry the original request key.",
                                    **identity(ref), reason="admission_wait_timeout", this_call_may_have_sent=False)
                saved = self._await(posted)
        self._bind_audit(audit, ref_for(saved), action_id=saved["action_id"])
        return saved

    def _cancel_original_process(self, ref, row, audit, previous):
        """Only an abandoned task's independently verified writer may be stopped."""
        from chancery.native.process import ProcessExit, native_writer_state
        from chancery.state.modeb_store import WriteEvidence

        if self.controller(ref.task_id) is not None or not ref.turn_id:
            return None
        prior = action_attempts(previous["receipt"])[-1] if previous and previous["receipt"] else {}
        local = prior.get("basis") == "original_process_signal"
        if local:
            return self._process_cancel_receipt(ref, previous["action_id"], audit, replayed=True)
        if not row["active"] or row["terminal_kind"] or row["prompt_phase"] not in ("sent", "confirmed"):
            return None
        with self.state.read() as db:
            original = native_binding(turn_record(db, ref))
        identity_ = original.writer_process_identity
        lease = self.state.leases.try_acquire("task", ref.task_id, owner_id=self.instance_id)
        if lease is None:
            return None
        with lease:
            status = native_writer_state(identity_)
            if status is not ProcessExit.ALIVE:
                if previous and status is ProcessExit.UNKNOWN and previous["phase"] == "sent":
                    raise ToolError("recovery_unavailable", "The original writer identity is not verified",
                                    reason="native_process_exit_unverified", **identity(ref),
                                    action_id=previous["action_id"])
                return None
            selected = load_json(row["selection"])["settings"]["resolved"]
            with self.native_access(ref, selected):
                with self.admission_write(task=ref, control=True) as tx:
                    current = select_operation(tx._db, ref.task_id)
                    if (ref_for(current) != ref or not current["active"] or current["terminal_kind"]
                            or native_binding(turn_record(tx._db, ref)) != original):
                        raise ToolError("binding_mismatch", "Original writer changed before cancellation")
                    ds.require_attached(current)
                    tx.claim_owner(ref.task_id, row["owner_epoch"], lease=lease, recovering=ref)
                    call = self.action_audit(tx, audit, ref)
                    if previous:
                        action = tx.arm_process_stop(ref, previous["action_id"], lease=lease)
                    else:
                        intent = {"command": "stop_original_process", "source_ref": {"connection_id": original.connection_id}}
                        draft = tx.begin_action(ref, "cancel", "original_process", fingerprint(intent),
                                                lease=lease, intent=intent, invocation_id=call)
                        arm = tx.arm(draft, lease=lease)
                        if not arm.may_send:
                            raise ToolError("send_unconfirmed", "Original cancellation already attempted")
                        action = arm.action
                lease.verify()
                state, sent = stop_owned_process(identity_)
            with self.state.write(task=ref, epoch=action.epoch, timeout=8) as tx:
                confirmed = sent and state is ProcessExit.EXITED
                tx.record_write(action, WriteEvidence("confirmed" if confirmed else "sent" if sent else "not_sent",
                                  None if sent else 0, "original_process_signal", zero_effect=not sent,
                                  native_confirmed=confirmed),
                                lease=lease)
            if state is ProcessExit.EXITED:
                self._confirm_writer_exit(ref, lease, timeout=8, verified_binding=original)
            return self._process_cancel_receipt(ref, action.action_id, audit, replayed=False)

    def _process_cancel_receipt(self, ref, action_id, audit, *, replayed):
        with self.state.read() as db:
            current = select_operation(db, ref.task_id, operation_id=ref.operation_id)
            head = self.modeb_projection.head(db, current)
            action = db.execute("SELECT phase,attempt FROM action WHERE action_id=?", (action_id,)).fetchone()
        self._bind_audit(audit, ref, action_id=action_id)
        return {**identity(ref), "action_id": action_id, "replayed": replayed,
                "delivery": {"phase": action["phase"], "attempt_no": action["attempt"]},
                "write_status": "not_written" if action["phase"] == "not_sent" else "written",
                "write_status_scope": "original_process_signal",
                **{k: head[k] for k in ("native_stop_confirmed", "prompt_terminal", "terminal_basis", "stop_reason")
                   if k in head}}

    def close_replay(self, db, row, audit):
        ref = ref_for(row)
        action = db.execute("""
            SELECT action_id,phase,attempt,receipt FROM action
            WHERE op=(SELECT id FROM operation WHERE operation_id=?) AND kind='close' ORDER BY id DESC LIMIT 1
        """, (ref.operation_id,)).fetchone()
        effect = ds.session_link(row).close_effect()
        if action is not None:
            return self._control_replay(row, action, audit, "close", effect)
        if load_json(row["head"]).get("closed"):
            return {**identity(ref), "action_id": None, "delivery": None, "task_closed": True, "replayed": True,
                    "native_close": "unconfirmed", "native_session_closed": False, "close_effect": effect,
                    "in_flight": bool(row["active"]), "prompt_terminal": row["terminal_kind"] is not None,
                    "write_status": "not_written", "write_status_scope": "business_action"}

    def _control_replay(self, row, action, audit, kind, effect):
        ref = ref_for(row)
        status = {"sent": "written", "confirmed": "written", "not_sent": "not_written"}.get(
            action["phase"], "unknown")
        self._bind_audit(audit, ref, action_id=action["action_id"])
        confirmed = kind == "close" and action["phase"] == "confirmed"
        attempt = action_attempts(action["receipt"])[-1] if action["receipt"] else {}
        observed = attempt.get("basis") in ("native_rpc_error", "native_rpc_timeout", "native_connection_lost",
                                             "native_close_unconfirmed")
        closed = load_json(row["head"]).get("closed") is True
        return {**identity(ref), "action_id": action["action_id"], "write_status": status, "replayed": True,
                "write_status_scope": "business_action", "native_session_closed": confirmed,
                **({"session_cleanup": attempt["session_cleanup"]} if "session_cleanup" in attempt else {}),
                **({"close_effect": effect, "task_closed": confirmed or closed, "native_close": "closed" if confirmed else
                    "pending" if action["phase"] in ("attempting", "sent") and not observed else "unconfirmed",
                    "delivery": {"state": action["phase"], "attempt_no": action["attempt"]}}
                   if kind == "close" else {})}

    def control(self, kind, task_id, audit):
        original = None
        with self.state.read() as db:
            row = select_operation(db, task_id)
            ref = ref_for(row)
            self._bind_audit(audit, ref)
            action = db.execute("""
                SELECT a.action_id,a.phase,a.attempt,a.receipt FROM action a JOIN operation o ON o.id=a.op
                WHERE o.operation_id=? AND a.kind=? ORDER BY a.id DESC LIMIT 1
            """, (ref.operation_id, kind)).fetchone()
            if kind != "close":
                ds.require_attached(row)
            effect = ds.session_link(row).close_effect() if kind == "close" else None
            codex_cancel = kind == "cancel" and ref.provider == "codex"
            if (kind == "close" and ref.provider in ("dsh", "grok") and effect["archive_native_session"]
                    and ref.turn_id is None and row["release_basis"] == "not_sent" and not row["active"]):
                prior = db.execute("""
                    SELECT o.operation_id,b.turn_id FROM operation o JOIN turn b ON b.op=o.id
                    WHERE o.task=? AND o.provider=? AND b.native_scope=? AND b.terminal_kind IS NOT NULL
                    ORDER BY b.prompt_seq DESC LIMIT 1
                """, (row["task_key"], ref.provider, row["session_scope"])).fetchone()
                if prior is not None:
                    original = native_binding(turn_record(db, Ref(task_id, prior["operation_id"], prior["turn_id"], ref.provider)))
            local_only = kind == "close" and ref.provider in ("dsh", "grok") and self._read_access(db, row)
        if kind == "cancel" and self.controller(ref.task_id) is None:
            if receipt := self._cancel_original_process(ref, row, audit, action):
                return receipt
        if action is not None and not codex_cancel:
            return self._control_replay(row, action, audit, kind, effect)
        if kind == "cancel" and action is None and (not row["active"] or row["terminal_kind"] is not None):
            raise ToolError("task_not_active", "The original turn is no longer active", task_id=task_id)
        if local_only:
            return self._close_local(task_id, audit, unavailable=ref)
        self._check_control_target(row, kind)
        if ref.turn_id is None and row["active"] and (kind == "cancel" or ref.provider in ("dsh", "grok")):
            controller = self.controller(task_id)
            if controller is not None and (kind == "cancel" or effect["archive_native_session"]):
                if reply := controller.stop_startup(ref, kind, audit):
                    return reply
        if codex_cancel:
            return self._cancel_codex(ref, row, audit)
        if kind == "close" and ref.provider == "codex" and not row["active"]:
            controller = self.controller(task_id)
            if controller is not None:
                try:
                    job = controller.post(lambda: self._close_local(task_id, audit, hot=controller))
                except ToolError:
                    if not controller.stopping.is_set():
                        raise
                    controller.join_after_stop(5)
                else:
                    return self._await(job)
        from chancery.state.modeb_store import has_unconfirmed_native_session

        if kind == "close" and (ref.provider not in ("dsh", "grok") or not effect["archive_native_session"]):
            return self._close_local(task_id, audit)
        if kind == "close" and ref.provider in ("dsh", "grok") and not has_unconfirmed_native_session(row) and not row["active"]:
            return self._close_local(task_id, audit)
        reopen = kind == "close" and (ref.turn_id is not None or original is not None) and not row["active"]
        reply = self._run_on_owner(ref, row, audit, lambda controller: controller.control(kind, audit),
                                   reopen=reopen, original=original)
        self._bind_audit(audit, ref_for(reply), action_id=reply["action_id"])
        return reply

    def _check_control_target(self, row, kind):
        ref = ref_for(row)
        if row["active"]:
            with self.state.read() as db:
                latest = select_operation(db, ref.task_id, operation_id=ref.operation_id)
                if not latest["is_current"] or kind == "cancel" and (not latest["active"] or latest["terminal_kind"]):
                    raise ToolError("task_not_active", "The original turn is no longer active", **identity(ref))
                if self.controller(ref.task_id) is None:
                    head = self.modeb_projection.head(db, latest)
                    if head.get("limitation") == "original_native_connection_unobservable":
                        raise ToolError("owner_conflict", "Another writer owns the original native operation",
                                        reason="original_operation_in_flight", **identity(ref))
        if ref.provider != "codex" and (kind != "close" or ref.provider in ("dsh", "grok")):
            if row["active"] and row["turn_id"] and row["prompt_phase"] is None and not self.controller(ref.task_id):
                raise ToolError("owner_unavailable", "No writer has armed the original prompt", **identity(ref))
            self._check_writer(row)

    def _cancel_codex(self, ref, row, audit):
        replayed = True
        if row["active"] and row["terminal_kind"] is None:
            try:
                replayed = self._run_on_owner(ref, row, audit, lambda owner: owner.cancel_codex(ref, audit), reopen=False)
            except ToolError as exc:
                if exc.code != "owner_unavailable":
                    raise
                with self.state.read() as db:
                    current = select_operation(db, ref.task_id, operation_id=ref.operation_id)
                if ref.turn_id is not None and current["terminal_kind"] is None:
                    replayed = self._cancel_abandoned_codex(ref, audit)
                elif current["terminal_kind"] is None:
                    raise
        with self.state.read() as db:
            row = select_operation(db, ref.task_id, operation_id=ref.operation_id)
            ref = ref_for(row)
            action = codex_cancel_action(db, ref)
            head = self.modeb_projection.head(db, row)
        action_id, phase, attempts = None, None, []
        if action is not None:
            action_id, phase = action["action_id"], action["phase"]
            attempts = action_attempts(action["receipt"]) if action["receipt"] else []
        self._bind_audit(audit, ref, action_id=action_id)
        terminal = head.get("terminal_basis")
        reply = {**identity(ref), "action_id": action_id, "replayed": replayed,
                 "write_status": {"sent": "written", "confirmed": "written", "not_sent": "not_written",
                                  None: "not_written"}.get(phase, "unknown"),
                 "write_status_scope": "business_action", "native_session_closed": False,
                 **{key: head[key] for key in ("state", "in_flight", "prompt_terminal")},
                 "stop_confirmation": ("process_exit" if terminal and terminal.get("event") == "original_native_process_exit"
                                       else "native_terminal" if terminal else "unconfirmed")}
        if attempts:
            reply["delivery"] = {"state": phase, "basis": attempts[-1].get("basis")}
        if terminal:
            reply["terminal_basis"] = terminal
        if overflow := head["progress"].get("native_frame_overflow"):
            reply["observation_end_basis"] = {"reason": "native_frame_overflow", **overflow}
        return reply

    def _cancel_abandoned_codex(self, ref, audit):
        from chancery.native.process import ProcessExit, native_writer_state
        from .observations import read_original_history

        lease = self.state.leases.try_acquire("task", ref.task_id, owner_id=self.instance_id)
        if lease is None:
            with self.state.read() as db:
                row = select_operation(db, ref.task_id, operation_id=ref.operation_id)
                head = self.modeb_projection.head(db, row)
            if head.get("recovery"):
                raise ToolError("recovery_unavailable", "Recovery of the original operation is in progress",
                                reason="recovery_in_progress", recovery=head["recovery"], **identity(ref))
            raise ToolError("owner_conflict", "Another writer holds the original operation", **identity(ref))
        with lease:
            with self.state.read() as db:
                row = select_operation(db, ref.task_id)
                ds.require_attached(row)
                if ref_for(row) != ref:
                    raise ToolError("binding_mismatch", "The original operation changed before cancel", **identity(ref))
                if row["terminal_kind"] or codex_cancel_action(db, ref) is not None:
                    return True
                original = native_binding(turn_record(db, ref))
            if (not row["active"] or not original.native_turn_id or not original.client_user_message_id
                    or native_writer_state(original.writer_process_identity) is not ProcessExit.EXITED):
                raise ToolError("owner_unavailable", "The original Codex turn or writer exit is unverified", **identity(ref))
            with self.state.write(task=ref) as tx:
                tx.claim_owner(ref.task_id, row["owner_epoch"], lease=lease, recovering=ref)
            with self.state.read() as db:
                row = select_operation(db, ref.task_id, operation_id=ref.operation_id)
            return not read_original_history(self, lease, ref, original, row, cancel=True, audit=audit)

    def _close_local(self, task_id, audit, *, unavailable=None, hot=None):
        with self.state.write(task=task_id) as tx:
            row = select_operation(tx._db, task_id)
            ref = ref_for(row)
            call = self.action_audit(tx, audit, ref)
            if unavailable is not None and (unavailable != ref or not self._read_access(tx._db, row)):
                raise ToolError("binding_mismatch", "Local close no longer matches the unavailable original")
            head = load_json(row["head"])
            if (not row["active"] and not head.get("closed") and head.get("lease")
                    and row["owner_id"] != self.instance_id):
                from chancery.state.modeb_locks import LeaseIdentity

                if self.state.active_lease_matches("task", task_id, LeaseIdentity(**head["lease"]),
                                                   owner_id=row["owner_id"], claim_id=head.get("claim_id")):
                    raise ToolError("owner_conflict", "The original owner still holds the task", **identity(ref))
            detach = unavailable is not None or ref.provider == "codex" and codex_hygiene.detach_on_close(tx, row)
            effect = ds.record_close(tx, row, local_only=detach)
            closed = tx.close_local(ref, invocation_id=call, provider_unavailable=unavailable is not None)
            in_flight = resolve_ref(tx._db, ref).active
            action_id = None
            if ref.provider == "agy" and ref.turn_id is None:
                # Return the actual zero-byte suppression receipt even on replay.
                proof = tx._db.execute("""
                    SELECT a.action_id FROM action a JOIN operation o ON o.id=a.op
                    WHERE o.operation_id=? AND a.kind='prompt' AND a.phase='not_sent'
                    AND json_extract(a.receipt,'$.attempts[0].basis')='task_closed'
                """, (ref.operation_id,)).fetchone()
                action_id = proof[0] if proof else None
                controller = self.controller(task_id)
                if action_id and controller and controller.current == ref and controller.native:
                    counters = controller.stderr_counters(controller.native.transport)
                    tx._db.execute("UPDATE task SET head=json_set(head,'$.stderr',json(?)) WHERE task_id=?",
                                   (dump_json(counters), task_id))
        visibility = {}
        if ref.provider == "codex":
            if closed and not in_flight and not detach:
                codex_hygiene.archive(self.state, task_id, "close", driver=hot.native if hot else None,
                                      options=self.settings)
            with self.state.read() as db:
                visibility = codex_hygiene.close_fields(select_operation(db, task_id))
        if controller := self.controller(task_id):
            controller.retire_when_idle.set()
            if not in_flight:
                controller.stop()
        return {**identity(ref), "action_id": action_id, "delivery": None, "task_closed": True, "close_effect": effect,
                "native_close": "unconfirmed", "native_session_closed": False, **visibility, "replayed": not closed,
                "in_flight": in_flight, "prompt_terminal": row["terminal_kind"] is not None,
                "write_status": "not_written", "write_status_scope": "business_action"}
