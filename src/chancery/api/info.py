"""Readiness, installation, and source evidence for the current server."""

from dataclasses import replace
from functools import partial
from pathlib import Path
import shutil
import stat
import sys
from threading import Event, Lock
from time import monotonic

from chancery import __version__
from chancery.agents import (
    PROBE_REASONS, _cutoff, _expired, public_inventory, route_rows,
    select_candidates,
)
from chancery.agents.catalog import (
    ModelCombination, NativeObservation, catalog_read, configuration_repair, observation_stale, public_catalog,
    with_newer_auth,
)
from chancery.agents.probe import (
    AGY_ADMISSION_MENU_SECONDS, AGY_AUTH_SECONDS, AGY_MENU_SECONDS, AgyProbes, match_agy_catalog,
    probe_grok_auth, probe_replacement,
)
from chancery.agents.quota import QUOTA_PROVIDERS, agy_quota_group, quota_summary
from chancery.agents.quota_alerts import lead
from chancery.agents.quota_service import QuotaService
from chancery.agents.routes import DISPLAY_NAMES, kimi_home_diagnostic, path_failure, program_file_identity, resolve_routes
from chancery.agents.subject import candidate_subject, subject
from chancery.api.identity import check_target_origin
from chancery.common import ToolError
from chancery.guide import render_guide_section
from chancery.hosts import CLAUDE_CEILING_BYTES, CODEX_CEILING_BYTES
from chancery.hosts.broker import codex_desktop_reason
from chancery.native import provider_status
from chancery.native.env import clean_child_env
from chancery.policy import gate
from chancery.policy.capabilities import matching_caveats
from chancery.policy.presentation import policy_report, posture_fields
from chancery.policy.selection import (
    RouteBinding, check_provider_delegation, check_provider_route, resolve_permissions, resolve_selection,
)
from chancery.providers import ADAPTED_EXECUTORS
from chancery.usage.budget import policy_usage
from chancery.usage.task_summary import task_summary

from .instructions import MODEL_CONFIGURATION_UNKNOWN, PROGRAM_FAILURES, model_configuration_hint
from . import modeb_info
from .source import SourceIdentity, _loaded

SERVER_INFO = {"name": "agent-chancery", "version": __version__}
DELEGATE_NAMES = {name.casefold(): provider for provider, display in DISPLAY_NAMES.items()
                  for name in (provider, display)}
DELEGATE_NAMES.update({
    "claude-code": "claude", "kimi-code": "kimi", "deepseek-harness": "dsh",
    "openai codex": "codex", "antigravity cli": "agy",
})
UNKNOWN_CATALOG_REASONS = {"native_catalog_not_requested", "native_catalog_requires_session"}
CODEX_CATALOG_FAILURE_SECONDS = 30


def _candidate_evidence(fact):
    return {key: fact[key] for key in ("blocker", "default_reason", "program_reason", "catalog_evidence", "capacity",
                                      "business_outcome")
            if key in fact}


def _catalog_refresh_fields(provider, catalog):
    native = catalog.get("observation") or {}
    menu = catalog.get("cli_menu") or {}
    failure = menu.get("last_failure_reason")
    refresh_error = native.get("last_refresh_error")
    if refresh_error:
        failure = refresh_error["reason"]
    reason = native.get("reason")
    if reason == "auth_required" or native.get("status") in {"unverified", "unsupported"}:
        if reason != "agy_acp_combination_unverified":
            failure = failure or reason
    stamp = catalog.get("observed_at") or (menu.get("auth") or {}).get("observed_at")
    return {"observed_at": stamp, "stale": bool(native.get("stale")) or _expired(stamp, _cutoff()),
            "last_failure_reason": failure,
            "refresh": {"tool": "info", "arguments": {"section": "agents", "provider": provider, "refresh": True}}}


def _agy_probe_failure(kind, attempt):
    status = attempt.get("status")
    if status in {"timeout", "error", "empty", "auth_required"}:
        return attempt.get("reason") or f"agy_{kind}_{'timed_out' if status == 'timeout' else status}"
    return None


def _client_path(role, display_path):
    try:
        exists = stat.S_ISREG(Path(display_path).expanduser().stat().st_mode)
    except (FileNotFoundError, NotADirectoryError):
        exists = False
    except OSError:
        exists = None
    return {"role": role, "path": display_path, "exists": exists}


def client_installation():
    return {
        "clients": {
            "claude": [
                _client_path("user_or_local_mcp", "~/.claude.json"),
                _client_path("project_mcp", ".mcp.json"),
                _client_path("project_skill", ".claude/skills/agent-chancery/SKILL.md"),
                _client_path("user_skill", "~/.claude/skills/agent-chancery/SKILL.md"),
            ],
            "codex": [_client_path("project_skill", ".agents/skills/agent-chancery/SKILL.md")],
            "agy": [
                _client_path("user_mcp", "~/.gemini/config/mcp_config.json"),
                _client_path("user_skill", "~/.gemini/config/skills/agent-chancery/SKILL.md"),
            ],
        },
        "scope": "Default locations relative to the MCP working directory and current user home.",
        "configuration_contents_read": False,
        "writes_performed": False,
        "boundary": "File existence cannot establish configuration, discovery, trust, or login. Custom paths were not probed.",
    }


class Info:
    def __init__(self, source, settings, tasks, audit, *, queues):
        self.source = source
        self.settings = settings
        self.tasks = tasks
        self._policy_reader = modeb_info.PolicyReader()
        self._source_cache = None
        self.audit = audit
        self.queues = queues
        self.routes = settings.get("agent_routes") or resolve_routes(settings, include_agy=True)
        self.programs = settings.get("agent_programs", {})
        self._version_locks = {name: Lock() for name in self.routes}
        self.observations = settings.get("agent_observations")
        self.binding = settings.get("policy_binding") or RouteBinding.from_settings(settings)
        self.quotas = QuotaService(
            self.routes, self.binding, state=tasks.state,
            cwd=lambda provider: self.settings.get("codex_catalog_workspace") if provider == "codex" else None,
            monotonic_clock=lambda: monotonic(),
            codex_binary=settings.get("codex_binary"),
        )
        self.settings["quota_service"] = self.quotas
        from chancery.agents.provider_bindings import BindingMonitor

        self.state = tasks.state
        self.binding_monitor = BindingMonitor(state=self.state)
        self._codex_menus = {}
        self._codex_failures = {}
        self._codex_pending = {}
        self._catalog_lock = Lock()
        if self.observations is not None:
            self.observations.agy_auth_lookup = self._agy_auth_observation
        self.settings["agy_working_mode_lookup"] = partial(
            modeb_info.read_agy_working_mode, tasks.state,
        )
        self.settings["agy_catalog_lookup"] = self._agy_catalog
        self.settings["agy_catalog_merge"] = self._combine_agy_observation
        self.settings["codex_catalog_lookup"] = self._codex_observation

    def _capacity_view(self, db, policy, *, providers, caller=None):
        state = self.tasks.state
        return modeb_info.capacity_view(state, db, policy, tuple(providers), caller)

    def _policy_read(self):
        return self._policy_reader.read(self.tasks.state)

    def supports_nested(self, provider):
        with self._policy_read() as (snapshot, _):
            rule = snapshot.document.same_family
            return provider in rule.allow or rule.max_depth > 1

    def _source_summary(self):
        source = self.source
        if not isinstance(source, SourceIdentity):
            return source.evidence()
        # Capture records are replaced by the loader on import or reload.
        # Tracking both sets also detects newly loaded untracked modules.
        loaded = dict(_loaded())
        with source._lock:
            entries = source._entries.copy()
        cached = self._source_cache
        if cached is not None and (loaded, entries) == cached[0]:
            return cached[1]
        evidence = source.evidence()
        self._source_cache = ((loaded, entries), evidence)
        return evidence

    def _usage(self, db, policy=None, providers=None):
        return policy_usage(db, policy, self.quotas.utc_clock(), providers=providers,
                            state_root=self.tasks.state.root)

    def _root_id(self):
        state = self.tasks.state
        return state.generation.state_root_id

    def _admission_view(self, *, include_success=False, include_usage=False, provider=None, scheduling_caller=None):
        state = self.tasks.state
        def inventory(db):
            return modeb_info.inventory(db, self.routes, include_success=include_success,
                                        success_connection=self.audit.connection_id, route_id=self.binding.route_id)
        try:
            caller = scheduling_caller() if scheduling_caller is not None else None
            with self._policy_read() as (snapshot, db):
                providers = (provider,) if provider else (name for name in self.routes if name != "claude")
                capacity = self._capacity_view(db, snapshot.document, providers=providers, caller=caller)
                usage = self._usage(db, snapshot.document) if include_usage else {}
                return (snapshot, capacity, None), inventory(db), usage
        except ToolError as exc:
            if exc.details.get("reason") == "model_catalog_invalid":
                raise
            with state.read() as db:
                usage = self._usage(db) if include_usage else {}
                saved = inventory(db)
            return (None, {}, exc.body()), saved, usage

    def selection(self, caller, *, admission=None, inventory=None, usage=None, scheduling_caller=None):
        """Read the candidate snapshot for this connection without launching a provider."""
        if admission is None:
            admission, inventory, usage = self._admission_view(include_usage=True, scheduling_caller=scheduling_caller)
        selection, _, _ = self._candidate_view(caller, admission, inventory, usage=usage)
        return selection

    def _candidate_view(self, caller, admission, inventory, *, provider=None, agents_page=False, refresh=None,
                        on_catalog_probe=None, on_quota_probe=None, usage=None, before_probe=None, success_db=None,
                        gate_request=None):
        routes = {name: route for name, route in self.routes.items()
                  if provider is None or provider == name}
        agy_menu, agy_cli = None, None
        snapshot, capacity, _ = admission
        catalog_path = snapshot.catalog_path if snapshot else None
        policy = snapshot.document if snapshot is not None else None
        if (agy := routes.get("agy")) is not None and path_failure(agy.path) is None:
            eligible = (self._admission_blocker("agy", caller, admission)[0] is None
                        and self._provider_policy_blocker(policy, "agy") is None)
            if eligible or refresh is False:
                query = provider == "agy" and refresh is not False
                agy_menu, agy_cli = self._agy_catalog(
                    agy, query=query, authenticate=query, force=refresh is True, include_stale=refresh is False,
                    on_catalog_probe=on_catalog_probe if query else None,
                    **({"before_probe": before_probe} if before_probe is not None else {}),
                )
        observed = {}
        if self.observations is not None:
            observed = {name: self.observations.get(route, include_stale=True) for name, route in routes.items()
                        if name != "claude"}
        if agy_menu is not None:
            observed["agy"] = self._combine_agy_observation(observed.get("agy"), agy_menu)
        fresh = {name: item for name, item in observed.items() if item is not None and not observation_stale(item)}
        ranking_family = None if policy and caller.family in policy.same_family.allow else caller.family
        programs = {name: self._current_program(name) for name in routes} if inventory is not None else {}

        def ranked_routes():
            if inventory is None:
                return ()
            return tuple(route_rows(inventory, routes, ranking_family, programs, self.observations, observed=fresh))

        routed = ranked_routes()
        entries = {name: (entry, reason) for name, entry, _, reason in routed}
        facts, unavailable, catalogs = {}, {}, {}
        binding_blockers = {}
        if policy is not None:
            from contextlib import nullcontext
            from chancery.agents import provider_bindings

            with self.state.read() if success_db is None else nullcontext(success_db) as db:
                cc_snap = provider_bindings.probe_live_cc_switch(db)
                for name in routes:
                    if name in policy.permissions:
                        current = provider_bindings.resolve_provider_binding(
                            db, policy, name, route_id=self.binding.route_id, cc_snapshot=cc_snap,
                            env=self.settings.get("env"),
                        )
                        binding_blockers[name] = current.admission_blocker
        for name, route in routes.items():
            entry, ranking = entries.get(name, (None, None))
            if name == "claude":
                facts[name] = {"default_dispatch": False, "reason": "caller_only", "blocker": "caller_only"}
            else:
                program_reason = ranking if ranking != "same_family" else None
                observation, fact, origin = self._route_admission(
                    route, caller, admission, program_reason, observed.get(name), fresh.get(name),
                    query=provider == name and refresh is not False, force=refresh is True,
                    on_catalog_probe=on_catalog_probe, on_quota_probe=on_quota_probe,
                    before_probe=before_probe,
                )
                if name == "grok" and observation is not observed.get(name):
                    # A refresh can change auth during admission. Publish the same evidence in the inventory.
                    fresh[name] = observation if observation is not None and not observation_stale(observation) else None
                    routed = ranked_routes()
                effectiveness = None
                if agents_page and observation is not None:
                    with self.tasks.state.read() as db:
                        reader = modeb_info.read_catalog_effectiveness
                        effectiveness = reader(
                            db, route, observation, connection_id=self.audit.connection_id,
                            route_id=self.binding.route_id, state_root_id=self._root_id(),
                        )
                elif success_db is not None and not fact.get("blocker") and route.path is not None:
                    program = observation.program if observation is not None else None
                    if program is None:
                        path, identity = self.quotas.route_key(name).program
                        program = (path, "cli" if name == "codex" else "acp", identity)
                    effectiveness = modeb_info.read_delegate_effectiveness(
                        success_db, route, program, connection_id=self.audit.connection_id,
                        route_id=self.binding.route_id, state_root_id=self._root_id(),
                    )
                if not fact.get("blocker") and binding_blockers.get(name):
                    fact.update(default_dispatch=False, blocker=binding_blockers[name], reason=binding_blockers[name])
                facts[name] = fact
                if pool := capacity.get("providers", {}).get(name):
                    fact["capacity"] = pool
                if entry is None:
                    fact.update(inventory_entry_present=False, default_dispatch=False)
                catalog = public_catalog(
                    name, observation, policy=policy, binding=self.binding,
                    unavailable=fact.get("blocker"), program_reason=fact.get("program_reason"),
                    effectiveness=effectiveness,
                    include_combinations=agents_page or gate_request is not None or (
                        not fact["default_dispatch"] and fact.get("missing_fields") != ["service_tier"]
                    ),
                )
                for option in catalog.get("combinations", ()):
                    # A failed refresh preserves the previous menu and its source.
                    # Strict admission still requires current evidence.
                    level = "catalog" if observation.catalog_status == "observed" else "declared"
                    option["subject"] = subject(name, self.binding.route_id, option["model"],
                                                level=level, override_path=catalog_path)
                    if origin and option["selectable"]:
                        try:
                            check_target_origin(name, origin, option["subject"],
                                                stale=catalog["status"] == "stale" or catalog.get("stale", False))
                        except ToolError as exc:
                            option.update(selectable=False, availability="unavailable", reason=exc.code)
                if (origin and not fact["default_dispatch"] and not fact.get("blocker")
                        and not any(row["selectable"] for row in catalog.get("combinations", ()))):
                    fact["blocker"] = fact.get("reason", "model_origin_unconfirmed")
                if name == "agy" and agy_cli is not None and agents_page:
                    catalog["cli_menu"] = self._agy_catalog_view(
                        agy_cli, policy, fact, observation, origin, catalog_path)
                if name == provider and refresh is not None:
                    catalog.update(_catalog_refresh_fields(name, catalog))
                fact["catalog_status"] = catalog["status"]
                if reason := catalog.get("reason"):
                    fact["catalog_reason"] = reason
                if native := catalog.get("observation"):
                    fact["catalog_evidence"] = native
                if business_outcome := catalog.get("business_outcome"):
                    fact["business_outcome"] = business_outcome
                catalogs[name] = catalog
            facts[name].setdefault("subject", subject(name, self.binding.route_id, None))
            if reason := facts[name].get("reason"):
                unavailable[name] = reason
        base = select_candidates(inventory, routes, ranking_family, routed=routed)
        candidates = [] if base is None else [row for row in base["candidates"] if row["family"] not in unavailable]
        selection = {"candidates": candidates, "unavailable": unavailable, "inventory_present": inventory is not None,
                     "candidate_scope": "default_dispatch", "route_facts": facts}
        table = self._delegate_table(selection, catalogs)
        if policy is not None and provider is None:
            quotas = self.quotas.read(policy, usage or {}, (name for name in routes if name in QUOTA_PROVIDERS),
                                      db=success_db)
            if gate_request is not None:
                self._gate_table(policy, table, facts, catalogs, quotas, usage, gate_request, catalog_path, db=success_db)
            for row in (*table["rows"], *(row for row in table["excluded"] if row["reason"] == "capacity_reached")):
                name = row["provider"]
                if quota := quotas.get(name):
                    model = (row.get("combination") or {}).get("dispatch", {}).get("model")
                    group = (agy_quota_group(model, override_path=catalog_path) if model is not None
                             else facts[name].get("quota_group"))
                    row["quota"] = quota_summary(quota, group=group, grouped=name == "agy")
        for fact in facts.values():
            fact.pop("resolved_effort", None)
        selection["candidate_checks"] = [row for row in table["rows"] if row["basis"] != "default_dispatch"]
        report = None
        if agents_page:
            report = public_inventory(inventory, routes, ranking_family, self._root_id(), routed=routed)
            report["catalogs"] = catalogs
            for entry in report["entries"]:
                family = entry["family"]
                entry["subject"] = facts[family]["subject"]
                entry.update(_candidate_evidence(facts[family]))
                if reason := unavailable.get(family):
                    entry.update(dispatchable=False, reason=reason)
        return selection, table, report

    @staticmethod
    def _delegate_table(selection, catalogs):
        candidates = {item["family"]: item for item in selection["candidates"]}
        rows, excluded = [], []
        for provider, fact in selection["route_facts"].items():
            candidate = candidates.get(provider)
            blocker, program = fact.get("blocker"), fact.get("program_reason")
            reason = blocker or (program if program != "probe_pending" else None)
            missing = {key: fact[key] for key in ("missing_fields", "selected", "repair") if key in fact}
            evidence = _candidate_evidence(fact)
            if reason:
                excluded.append({"provider": provider, "reason": reason, **evidence, **missing})
                continue

            catalog = catalogs.get(provider, {})
            if candidate is not None:
                basis, combination = "default_dispatch", None
            else:
                can_choose = fact.get("inventory_entry_present", True) and missing.get("missing_fields") != ["service_tier"]
                options = catalog.get("combinations", ()) if can_choose else ()
                selectable = (row for row in options if row["selectable"] and row["availability"] != "stale")
                combination = min(selectable, key=lambda row: row["availability"] != "available", default=None)
                basis = "explicit_dispatch" if combination is not None else "needs_verification"

            limitations = []
            if candidate is not None:
                auth = candidate["auth"]
                if auth["stale"]:
                    limitations.append("auth_observation_expired")
                elif auth["status"] != "authenticated":
                    limitations.append(f'auth_{auth["status"]}')
                if auth.get("probe_timed_out"):
                    limitations.append("auth_probe_timed_out")
                limitations.extend(flag for flag in ("startup_probe_timed_out", "version_probe_timed_out")
                                   if candidate.get(flag))
            elif catalog.get("auth") != "authenticated":
                limitations.append("auth_unknown")
            native = evidence.get("catalog_evidence", {})
            stale_catalog = catalog.get("status") == "stale"
            if stale_catalog:
                limitations.append("native_observation_expired")
            if refresh_error := native.get("last_refresh_error"):
                limitations.append(refresh_error["reason"])
            if combination is not None and (reason := combination.get("reason")):
                if reason not in {"no_success_on_this_route", "success_scope_unknown"}:
                    limitations.append(reason)
            if not selection["inventory_present"]:
                limitations.append("inventory_not_available")
            elif fact.get("inventory_entry_present") is False:
                limitations.append("inventory_entry_not_available")
            catalog_reason = catalog.get("reason")
            if not stale_catalog and catalog_reason and (candidate is None or catalog_reason not in UNKNOWN_CATALOG_REASONS):
                limitations.append(catalog_reason)

            row = {"provider": provider, "basis": basis, "limitations": list(dict.fromkeys(limitations)),
                   "work_scope": None, "deliverable": None, **evidence}
            if "subject" in fact:
                row["subject"] = (combination or {}).get("subject", fact["subject"])
            if combination is not None:
                row["combination"] = {key: combination[key] for key in ("dispatch", "selectable", "availability")}
                row["combination"]["evidence"] = {key: catalog[key] for key in ("observed_at", "source")}
                outcome = combination.get("business_outcome", {})
                if outcome.get("state") == "succeeded":
                    row["combination"]["business_outcome"] = outcome
            if (candidate is None or catalog.get("status") == "stale"
                    or refresh_error
                    or (catalog_reason and catalog_reason not in UNKNOWN_CATALOG_REASONS)):
                row["read"] = catalog_read(provider)
            row.update(missing)
            rows.append(row)
        return {"rows": rows, "excluded": excluded, "candidate_scope": selection["candidate_scope"],
                "inventory_present": selection["inventory_present"]}

    def _gate_table(self, policy, table, facts, catalogs, quotas, usage, request, catalog_path=None, *, db=None):
        # A default row can hide other qualified configurations on the same harness.
        from chancery.agents import provider_bindings

        choices = {}
        now = self.quotas.utc_clock().timestamp()
        cc_snap = provider_bindings.probe_live_cc_switch(db)
        for row in (*table["rows"], *table["excluded"]):
            provider = row["provider"]
            if provider not in policy.permissions:
                continue
            fact = facts[provider]
            defaults = policy.defaults.get(provider)
            model = fact["subject"]["model"]["value"] or getattr(defaults, "model", None)
            effort = fact.get("resolved_effort", getattr(defaults, "effort", None))
            source = gate.native_quota(self.quotas, provider, quotas.get(provider, {}), policy=policy, db=db)
            pbind = provider_bindings.resolve_provider_binding(
                db, policy, provider, route_id=self.binding.route_id, cc_snapshot=cc_snap, quota_report=source,
                env=self.settings.get("env"),
            )
            binding_blocker = pbind.admission_blocker
            posture = policy.posture.get(provider)
            tier = posture.tier if posture else None
            recent = usage.get(provider, {})
            budget = policy.budget.get(provider)
            if "combination" not in row:
                blocker = row.get("reason") or fact.get("default_reason") or binding_blocker
                option = gate.candidate(provider, model, effort, source, recent, budget, blocker=blocker,
                                        posture_tier=tier, now=now, override_path=catalog_path,
                                        billing_model=pbind.billing_model)
                choices[option] = row
            catalog = catalogs.get(provider, {})
            for item in catalog.get("combinations", ()):
                blocker = row.get("reason") or binding_blocker
                if not item["selectable"] or item["availability"] == "stale":
                    blocker = blocker or item.get("reason", "unavailable")
                option = gate.candidate(provider, item["model"], item["effort"], source, recent, budget,
                                        blocker=blocker, posture_tier=tier, now=now, override_path=catalog_path,
                                        billing_model=pbind.billing_model)
                combination = {k: item[k] for k in ("dispatch", "selectable", "availability")}
                choices.setdefault(option, {**row, "subject": item["subject"], "basis": "explicit_dispatch",
                                            "combination": combination})

        outcome = gate.choose(policy.capabilities, list(choices), request)
        table.update(gate.decision_fields(outcome))
        rows = []
        for target in outcome.ranked_qualified:
            row = dict(choices[target])
            caveats = matching_caveats(policy.capabilities, target, request.conditions)
            if caveats:
                row["caveats"] = list(caveats)
            rows.append(row)
        kept = {r["provider"] for r in rows}
        blocked = {item["provider"]: item["blocker"] for item in outcome.blocked_qualified}
        for row in table["rows"]:
            if row["provider"] not in kept:
                reason = blocked.get(row["provider"], "outside_qualified_tier")
                table["excluded"].append({"provider": row["provider"], "reason": reason})
        table["rows"] = rows
        table["candidate_scope"] = "qualified"
        table["selected"] = outcome.selected.summary_dict()

    def _attach_pacing_and_budget(self, table, current, db, usage, *, request=None):
        if not table.get("rows") or current is None or db is None:
            return
        from chancery.agents.models import canonical_model_id
        from chancery.usage.economics_cli import evaluate_pacing_and_ranking
        from chancery.usage.pricing import Pricing

        row_providers = list(dict.fromkeys(
            r["provider"] for r in table["rows"] if self.quotas.allowed(current.document, r["provider"])
        ))
        if not row_providers:
            return
        now = self.quotas.utc_clock()
        raw_reports = self.quotas.read(current.document, usage, row_providers, db=db)
        q_reports = {
            p: gate.native_quota(self.quotas, p, raw_reports.get(p, {}), policy=current.document, db=db)
            for p in row_providers
        }
        state_root = getattr(self.tasks.state, "root", None)
        pricing = (
            Pricing.for_state_root(state_root, preferences=current.document.pricing)
            if state_root is not None else Pricing(preferences=current.document.pricing)
        )
        explicit_cands = []
        row_keys = []
        for r in table["rows"]:
            p = r["provider"]
            if p not in row_providers:
                row_keys.append(None)
                continue
            combo = (r.get("combination") or {}).get("dispatch") or {}
            subj_model = ((r.get("subject") or {}).get("model") or {}).get("value")
            defaults = current.document.defaults.get(p)
            m = combo.get("model") or subj_model or (defaults.model if defaults else None)
            e = combo.get("reasoning_effort") or (defaults.effort if defaults else None)
            explicit_cands.append((p, m, e, None))
            canon_m = canonical_model_id(m, p) if m else None
            row_keys.append((p, canon_m, e))
        ranking = evaluate_pacing_and_ranking(
            db, current.document, pricing, q_reports, usage,
            providers=row_providers, now=now, binding=self.binding,
            request=request, catalog_path=current.catalog_path,
            explicit_candidates=explicit_cands,
        )
        table["recommended_order"] = ranking["ranked"]
        table["spillover_active"] = ranking["spillover_active"]
        by_key = {(item["provider"], item["model"], item["effort"]): item for item in ranking["ranked"]}
        by_prov = {item["provider"]: item for item in ranking["ranked"]}
        for r, rkey in zip(table["rows"], row_keys):
            if rkey is None:
                continue
            info_item = by_key.get(rkey) or by_prov.get(r["provider"])
            if info_item is not None:
                r["estimated_budget"] = info_item["estimate"]
                r["pacing_rationale"] = info_item["rationale"]
                if info_item.get("api_channel_tag"):
                    r["api_channel"] = {
                        "tag": info_item["api_channel_tag"],
                        "pricing_mode": info_item.get("pricing_mode"),
                    }

    def list_delegates(self, args, *, caller, scheduling_caller=None):
        if "caller_model_origin" in args:
            caller = caller.with_origin(args["caller_model_origin"])
        admission, inventory, usage = self._admission_view(include_usage=True, scheduling_caller=scheduling_caller)
        snapshot, capacity, _ = admission
        request = None
        if snapshot is not None and (snapshot.document.capabilities or args.keys() & set(gate.INTENT)):
            request = gate.request_for(self.tasks, caller, args)
        with self.tasks.state.read() as db:
            success_db = db if db is not None and modeb_info.delegate_success_index(db) else None
            _, table, _ = self._candidate_view(caller, admission, inventory, usage=usage, success_db=success_db,
                                               gate_request=request)
        if snapshot is None:
            table["lead_quota_alert"] = lead(self.quotas, None, None, caller)
        else:
            # Candidate assembly may span a policy publication. Read authorization with the meter.
            with self._policy_read() as (current, db):
                table["lead_quota_alert"] = lead(self.quotas, current.document, db, caller,
                                                 model=args.get("caller_model"), catalog_path=current.catalog_path)
                self._attach_pacing_and_budget(table, current, db, usage, request=request)
        posture = snapshot.document.posture if snapshot is not None else {}
        for row in (*table["rows"], *table["excluded"]):
            provider = row["provider"]
            if "reason" in row and (row["reason"] in {"caller_only", "same_family"} or snapshot is None
                                    or self._provider_policy_blocker(snapshot.document, provider) is not None):
                continue
            if provider in posture:
                row["posture"] = posture_fields(posture[provider])
            if recent := {k: v for k, v in usage.get(provider, {}).items() if k not in ("cost_budget", "usage_cost")}:
                row["recent_usage"] = recent
        if snapshot is not None and (hint := self.quotas.legacy_hint(snapshot.document)):
            table["quota_hint"] = hint
        requested = args.get("requested_name")
        return {"scope": "current_connection",
                **({"active_overrides": list(snapshot.overrides)} if snapshot and snapshot.overrides else {}),
                **({"requested": self._requested_delegate(requested, table)} if requested is not None else {}),
                **({"concurrency": capacity} if "max_open" in capacity else {}),
                **table}

    @staticmethod
    def _requested_delegate(name, table):
        provider = DELEGATE_NAMES.get(" ".join(name.casefold().split()))
        result = {"name": name}
        if provider is None:
            return {**result, "status": "unavailable", "reason": "unknown_delegate"}
        if provider != "claude" and provider not in ADAPTED_EXECUTORS:
            return {**result, "provider": provider, "status": "unavailable", "reason": "adapter_unavailable"}
        for excluded in table["excluded"]:
            if excluded["provider"] == provider:
                return {**result, "provider": provider, "status": "unavailable", "reason": excluded["reason"],
                        **_candidate_evidence(excluded)}
        for row in table["rows"]:
            if row["provider"] == provider:
                status = "needs_verification" if row["basis"] == "needs_verification" else "available"
                return {**result, "provider": provider, "status": status, "reason": row["basis"],
                        **_candidate_evidence(row)}
        return {**result, "provider": provider, "status": "needs_verification", "reason": "route_not_configured"}

    def _admission_blocker(self, provider, caller, admission):
        snapshot, capacity, error = admission
        if caller.source == "conflict":
            return "caller_identity_conflict", None
        if error is not None:
            return ("same_family" if caller.family == provider else error["reason"]), None
        try:
            origin = caller.check_delegation(
                provider, rule=snapshot.document.same_family, context=self.settings.get("delegation_context"),
                parent_origin=getattr(self.tasks, "confirmed_parent_origin", None),
            )
        except ToolError as exc:
            return ("same_family" if exc.code == "same_provider_delegation" else exc.code), None
        if pool := capacity.get("providers", {}).get(provider):
            return (None if pool["eligible_now"] else "capacity_reached"), origin
        if capacity.get("available") == 0:
            return "capacity_reached", origin
        return None, origin

    def _route_admission(self, route, caller, admission, program_reason, observation, fresh, *, query=False, force=False,
                         on_catalog_probe=None, on_quota_probe=None, before_probe=None):
        provider = route.family
        snapshot, _, _ = admission
        blocker, origin = self._admission_blocker(provider, caller, admission)
        policy = snapshot.document if snapshot is not None else None
        if blocker is None:
            blocker = self._provider_policy_blocker(policy, provider)
        if provider == "grok" and query and force and program_reason == "auth_required":
            program_reason = None  # Explicit login retry still requires a launchable binary.
        program_reason = program_reason or PROBE_REASONS.get(path_failure(route.path))
        if provider == "codex":
            workspace = self.settings.get("codex_catalog_workspace")
            observation = self._codex_observation(
                route, query=query and blocker is None and program_reason is None, workspace=workspace, force=force,
                on_catalog_probe=on_catalog_probe, on_quota_probe=on_quota_probe,
                **({"before_probe": before_probe} if before_probe is not None else {}),
            )
            fresh = observation if observation is not None and not observation_stale(observation) else None
        if (provider == "grok" and query and not blocker and not program_reason
                and (force or fresh is None) and self.observations is not None):
            if before_probe:
                before_probe()
            launch = program_file_identity(route.path)
            result = probe_grok_auth(route.path, env={**clean_child_env(), "GROK_HOME": route.home})
            status = result["status"]
            ok = status == "authenticated"
            if on_catalog_probe:
                on_catalog_probe(None if ok else status, result.get("reason"))
            menu = result.get("menu") if ok else None
            current, names, efforts, effort = menu or (None, (), (), None)
            failure = result.get("reason") or ("native_catalog_empty" if ok else status)
            observation = NativeObservation(
                result["observed_at"], auth=status if status in ("authenticated", "auth_required") else "unknown",
                model_names=names, default_model=current, default_effort=effort,
                combinations=tuple(ModelCombination(model, level) for model, _ in names
                                   for level in (efforts if model == current and efforts else (None,))),
                complete_effort_menus=frozenset([current]) if efforts and current else frozenset(),
                accepts_unlisted_models=ok and result.get("accepts_unlisted_models", False),
                catalog_status="observed" if ok and names else "unverified",
                catalog_reason=None if names else failure,
                catalog_error_stage=None if names else "grok_acp_probe", catalog_source=result["source"],
            )
            self.observations.record(provider, {"entry_id": route.entry_id, "path": route.path},
                                     observation, launch_identity=launch)
            observation = self.observations.get(route, include_stale=True)
            fresh = observation if observation is not None and not observation_stale(observation) else None
        if program_reason in (None, "probe_pending") and fresh is not None and fresh.auth == "auth_required":
            program_reason = "auth_required"

        details = {}
        default_reason = None
        if blocker is None:
            try:
                selected = resolve_selection(policy, provider, binding=self.binding, observation=fresh)
                model = selected["settings"]["resolved"].get("model")
                details["resolved_effort"] = selected["settings"]["resolved"].get("reasoning_effort")
                details["subject"] = candidate_subject(provider, self.binding.route_id, model, fresh,
                                                       override_path=snapshot.catalog_path)
                check_target_origin(provider, origin, details["subject"])
            except ToolError as exc:
                default_reason = exc.code if exc.code == "model_origin_unconfirmed" else exc.details.get("reason", exc.code)
                if missing := exc.details.get("missing_fields"):
                    details.update(missing_fields=missing, selected=exc.details["selected"],
                                   repair=configuration_repair(provider, missing))
            else:
                if provider == "agy" and (group := details["subject"]["account_scope"]["value"]):
                    details["quota_group"] = group
        reason = blocker or default_reason or program_reason
        return observation, {"default_dispatch": reason is None,
                             **({"reason": reason} if reason else {}),
                             **({"blocker": blocker} if blocker else {}),
                             **({"default_reason": default_reason} if default_reason else {}),
                             **({"program_reason": program_reason} if program_reason else {}),
                             **details}, origin

    def _provider_policy_blocker(self, policy, provider):
        try:
            resolve_permissions(policy, provider, self.binding)
            check_provider_delegation(policy, provider)
        except ToolError as exc:
            return exc.details.get("reason", exc.code)
        return None

    def _agy_auth_observation(self, route):
        probes = AgyProbes(self.tasks.state, route)
        return self._agy_auth(probes, probes.read("auth").get("evidence"))

    @staticmethod
    def _agy_auth(probes, auth, *, include_stale=False):
        if auth is None or probes.identity != program_file_identity(probes.path):
            return None
        menu = auth.get("menu", {})
        current = {item["id"]: item["currentValue"] for item in menu.get("configOptions", ())}
        observation = NativeObservation(
            observed_at=auth["observed_at"], auth=auth["status"], auth_observed_at=auth["observed_at"],
            default_model=current.get("model"), default_effort=current.get("thought_level"),
            catalog_source=auth["source"], catalog_status="unverified", catalog_reason="agy_acp_combination_unverified",
            program=(probes.path, "acp", probes.identity),
        )
        return observation if include_stale or not observation_stale(observation) else None

    def _agy_catalog(self, route, *, query=False, authenticate=False, workspace=None, force=False, include_stale=False,
                     on_catalog_probe=None, before_probe=None):
        """A cache read never acquires a probe lock or starts a native process."""
        if query and path_failure(route.path) is not None:
            return None, None
        probes = AgyProbes(self.tasks.state, route, cwd=workspace)
        if probes.identity is None:
            return None, None
        model_cache = probes.read("menu")
        attempts = []
        on_probe = attempts.append if on_catalog_probe is not None else None
        probe_options = {"before_probe": before_probe} if before_probe is not None else {}
        try:
            if query and (authenticate or not self._agy_menu_evidence(model_cache)):
                timeout = AGY_MENU_SECONDS if authenticate else AGY_ADMISSION_MENU_SECONDS
                model_cache = probes.run("menu", timeout=timeout, force=force, on_probe=on_probe, **probe_options)
            auth_cache = (probes.run("auth", timeout=AGY_AUTH_SECONDS, force=force, on_probe=on_probe, **probe_options)
                          if query and authenticate else probes.read("auth"))
        finally:
            if attempts:
                outcomes = [(result.get("status"), _agy_probe_failure(kind, result) or result.get("reason"))
                            for kind, result in attempts]
                # Prefer the most recent failure among the probes this call actually ran.
                status, reason = next((outcome for outcome in reversed(outcomes) if outcome[0] is None or outcome[1]),
                                      outcomes[0])
                on_catalog_probe(status, reason)
        auth_evidence = auth_cache.get("evidence")
        observation = self._agy_auth(probes, auth_evidence, include_stale=include_stale)
        models = model_cache.get("evidence") if include_stale else self._agy_menu_evidence(model_cache)
        if probes.identity != program_file_identity(route.path):
            return None, None
        attempt = model_cache.get("attempt") or {}
        auth_attempt = auth_cache.get("attempt") or {}
        if query and not authenticate and models is None and not (observation and observation.auth == "auth_required"):
            status = attempt.get("status")
            reason = {"pending": "agy_menu_pending", "timeout": "agy_menu_timed_out"}.get(status, "agy_menu_unavailable")
            raise ToolError("provider_unavailable", "The agy model menu is not ready.",
                            provider="agy", reason=reason, read=catalog_read("agy"))
        if models is None and not (attempt or include_stale and auth_attempt):
            return observation, None
        if models is None:
            models = {"source": "agy_models_cli", "observed_at": attempt.get("observed_at"),
                      "status": attempt.get("status", "unverified"), "items": [], "limitations": []}
        auth_fresh = observation is not None and not observation_stale(observation)
        merged = match_agy_catalog(models, auth_evidence if auth_fresh else {})
        options = tuple(
            ModelCombination(item["dispatch"]["model"], item["dispatch"]["reasoning_effort"], item["combination_id"])
            for item in merged["items"] if "combination_dispatch" in item
        )
        if options:
            observation = replace(observation, observed_at=models["observed_at"], combinations=options,
                                  catalog_source=models["source"], catalog_status="observed", catalog_reason=None)
        elif observation is None and models["observed_at"] is not None:
            observation = NativeObservation(
                observed_at=models["observed_at"], catalog_source=models["source"], catalog_status="unverified",
                catalog_reason="agy_acp_combination_unverified", program=(route.path, "acp", probes.identity),
            )
        view = {**merged, "auth": {key: auth_attempt[key] for key in ("status", "source", "observed_at")
                                    if key in auth_attempt}}
        timing = {field: result["elapsed_ms"] for field, result in (("models_ms", attempt), ("auth_ms", auth_attempt))
                  if "elapsed_ms" in result}
        if timing:
            view["timing"] = timing
        if attempt.get("status") not in (None, "observed"):
            view["last_attempt_status"] = attempt["status"]
        failures = [(result.get("observed_at", ""), reason)
                    for kind, result in (("menu", attempt), ("auth", auth_attempt))
                    if (reason := _agy_probe_failure(kind, result))]
        if failures:
            view["last_failure_reason"] = max(failures, key=lambda failure: failure[0])[1]
        return observation, view

    @staticmethod
    def _agy_menu_evidence(cache):
        menu = cache.get("evidence")
        return menu if menu is not None and not _expired(menu["observed_at"], _cutoff()) else None

    @staticmethod
    def _combine_agy_observation(native, menu):
        if native is None:
            return menu
        if menu is not None and observation_stale(native) and menu.observed_at >= native.observed_at:
            return menu
        if menu is None or observation_stale(menu) or not native.program_identity or native.program != menu.program:
            return native
        merged = with_newer_auth(native, menu)
        if menu.combinations and not native.combinations:
            return replace(menu, auth=merged.auth, auth_observed_at=merged.auth_stamp)
        combinations = {(item.model, item.effort): item for item in merged.combinations}
        aliases = {item.combination_id for item in merged.combinations if item.combination_id is not None}
        for item in menu.combinations:
            key = item.model, item.effort
            if item.combination_id in aliases:
                continue
            if key in combinations:
                saved = combinations[key]
                if saved.combination_id is None:
                    combinations[key] = replace(saved, combination_id=item.combination_id)
            elif item.model not in native.complete_effort_menus:
                combinations[key] = item
        return replace(merged, combinations=tuple(combinations.values()))

    def _agy_catalog_view(self, menu, policy, fact, observation, caller_origin=None, catalog_path=None):
        items = []
        for original in menu["items"]:
            item = original.copy()
            if "dispatch" in item:
                try:
                    args = item["dispatch"]
                    alias = observation.alias(item["combination_id"]) if observation is not None else None
                    if (fact.get("blocker") or fact.get("program_reason") or alias is None
                            or observation_stale(observation)
                            or (alias.model, alias.effort) != (args["model"], args["reasoning_effort"])):
                        raise ToolError("provider_unavailable", "The provider is unavailable.")
                    resolve_selection(policy, "agy", binding=self.binding, model=args["model"],
                                      reasoning_effort=args["reasoning_effort"], observation=observation)
                    check_target_origin("agy", caller_origin,
                                        candidate_subject("agy", self.binding.route_id, args["model"], observation,
                                                          override_path=catalog_path))
                except ToolError:
                    item.pop("dispatch", None)
                    item.pop("combination_dispatch", None)
            items.append(item)
        return {**menu, "items": items}

    def _codex_observation(self, route, *, query=False, workspace=None, program=None, force=False, on_catalog_probe=None,
                           on_quota_probe=None, before_probe=None):
        if route.path is None or (not query and not self._codex_menus):
            return None
        workspace = str(Path(workspace or Path.cwd()).absolute())
        path = self.quotas.codex_executable(route, workspace)
        identity = program_file_identity(path) if path is not None else None
        if identity is None or (program is not None and program != (path, identity)):
            return None
        key = route.entry_id, workspace, path, identity

        def program_is_current():
            return (self.quotas.codex_executable(route, workspace) == path
                    and program_file_identity(path) == identity)

        if not query:
            # Admission may hold the policy and state transaction. A catalog
            # lookup there may only read the published, in-memory observation.
            return self._codex_menus.get(key)
        with self._catalog_lock:
            previous = self._codex_menus.get(key)
            now = monotonic()
            if not force and previous is not None:
                retry_at = self._codex_failures.get(key)
                if (retry_at is not None and now < retry_at
                        or retry_at is None and not observation_stale(previous)):
                    return previous
            pending = self._codex_pending.get(key)
            if pending is None:
                self._codex_pending[key] = Event()
        from chancery.agents.codex_catalog import CATALOG_SECONDS, read_codex_catalog

        if pending is not None:
            pending.wait(CATALOG_SECONDS)
            return self._codex_menus.get(key) if program_is_current() else None
        try:
            from chancery.native.codex.connection import app_server_argv, child_environment

            if not program_is_current():
                return None
            env = child_environment(route.home, env=self.quotas.env)
            argv = app_server_argv(path)
            quota_options = {}
            if self.tasks.state is not None:
                quota_key = self.quotas.route_key("codex")
                if (quota_key is not None and quota_key.entry_id == route.entry_id
                        and quota_key.cwd == workspace and quota_key.program == (path, identity)):
                    quota_options["quota_probe"] = partial(self.quotas.catalog_quota, quota_key,
                                                           on_probe=on_quota_probe)
                else:
                    quota_options["read_quota"] = False
            observed = None
            if before_probe is not None:
                before_probe()
            try:
                observed = read_codex_catalog(argv, workspace, env, **quota_options)
                if observed.catalog_status == "observed" and not observed.combinations:
                    observed = replace(observed, catalog_status="unverified", catalog_reason="native_catalog_empty",
                                       catalog_error_stage="list")
            finally:
                if on_catalog_probe is not None:
                    if observed is None:
                        on_catalog_probe(None, None)
                    else:
                        on_catalog_probe(observed.catalog_status, observed.catalog_reason)
            if not program_is_current() or observed.program != (path, "cli", identity):
                return None
            with self._catalog_lock:
                # A replaced executable cannot provide evidence for this route.
                for scope in tuple(self._codex_menus):
                    if scope != key and scope[:2] == key[:2]:
                        self._codex_menus.pop(scope)
                        self._codex_failures.pop(scope, None)
                if observed.catalog_status != "observed":
                    self._codex_failures[key] = monotonic() + CODEX_CATALOG_FAILURE_SECONDS
                    if previous is not None and previous.catalog_status == "observed" and previous.combinations:
                        observed = replace(previous, last_refresh_error={
                            "reason": observed.catalog_reason, "stage": observed.catalog_error_stage,
                            "observed_at": observed.observed_at, "timing": observed.catalog_timing,
                        })
                else:
                    self._codex_failures.pop(key, None)
                self._codex_menus[key] = observed
            return observed
        finally:
            with self._catalog_lock:
                self._codex_pending.pop(key).set()

    def _current_program(self, provider):
        startup = self.programs.get(provider)
        if (startup and startup["path"] and "file_identity" in startup
                and startup["file_identity"] != program_file_identity(startup["path"])):
            return None
        return startup

    def _refresh_versions(self, provider):
        for name, route in self.routes.items():
            if provider and provider != name or not route.path or name not in self.programs:
                continue
            if self._current_program(name) is not None:
                continue
            with self._version_locks[name]:
                if self._current_program(name) is not None:
                    continue
                if name != "claude":
                    try:
                        with self._policy_read() as (snapshot, _):
                            check_provider_route(snapshot.document, name, self.binding)
                    except ToolError:
                        continue
                # Never run a child while holding a database or policy snapshot.
                if updated := probe_replacement(route):
                    self.programs[name] = updated

    def _provider_status(self, provider):
        startup = self._current_program(provider)
        route = self.routes.get(provider)
        if startup is None:
            # Legacy provider_status can start a --version child when no
            # observation is supplied. Inventory reads only project saved facts.
            startup = {"path": route.path if route is not None else None, "version": None, "probe": "unverified"}
            if route is not None:
                with self.tasks.state.read() as db:
                    saved = modeb_info.program_observation(db, route)
                if saved is not None:
                    startup.update(version=saved.get("settings", {}).get("version"), probe=saved["status"])
        if provider != "agy":
            return provider_status(provider, self.settings, startup_observation=startup)
        path = route.path if route is not None else None
        installed = path_failure(path) is None
        return {
            "provider": provider,
            "binary": path or self.settings.get("agy_binary") or "agy",
            "installed": installed,
            "binary_available": installed,
            "available": installed,
            "availability": "not_live_verified" if installed else "unavailable",
            "version": startup["version"] if installed and startup is not None else None,
            "version_probe_ok": installed and startup is not None and startup["probe"] == "ok",
            "transport": "acp_stdio",
            "limitations": ["Installation does not verify authentication, ACP configuration or actual execution."],
            "evidence_scope": "installation_only",
        }

    @staticmethod
    def _diagnostics(caller):
        diagnostics = []
        if caller.family == "unknown":
            diagnostics.append("Caller family is unknown. Set serve --caller-family; same-family candidates have not been filtered.")
        if message := kimi_home_diagnostic():
            diagnostics.append(message)
        return diagnostics

    def _quota_view(self, provider, *, strict=False, include_tasks=False, caller=None, scheduling_caller=None, model=None):
        providers = (provider,) if provider else QUOTA_PROVIDERS
        with self._policy_read() as (snapshot, db):
            usage = self._usage(db, snapshot.document, providers)
            policy = snapshot.document
            read_db = db
            quotas = self.quotas.read(policy, usage, providers, strict=strict, db=read_db)
            hint = self.quotas.legacy_hint(policy, db=read_db) if provider == "codex" else None
            tasks = (task_summary(db, quotas, self.binding.route_id, now=self.quotas.utc_clock())
                     if include_tasks else {})
            if include_tasks:
                tasks["lead_quota_alert"] = lead(self.quotas, policy, db, caller, model=model,
                                                 catalog_path=snapshot.catalog_path)
                scheduler = scheduling_caller() if scheduling_caller else None
                slots = self._capacity_view(db, policy, providers=quotas, caller=scheduler)
                blocked = {}
                for name in quotas:
                    reason, origin = self._admission_blocker(name, caller, (snapshot, slots, None))
                    # A policy default alone cannot verify a required distinct native origin.
                    if reason or origin:
                        blocked[name] = reason or "model_origin_unconfirmed"
                tasks.update(modeb_info.quota_projections(
                    db, self.quotas, policy, quotas, usage, catalog_path=snapshot.catalog_path,
                    providers=providers, blocked=blocked, slots=slots))
        return quotas, hint, tasks

    def call(self, args, *, caller, on_catalog_probe=None, on_quota_probe=None, scheduling_caller=None,
             before_probe=None):
        section = args.get("section")
        provider = args.get("provider")
        if section == "guide":
            return render_guide_section()
        if section == "calls":
            return self.audit.page(provider, args.get("cursor"), args.get("limit", 20),
                                   include_probes=args.get("include_probes", False))
        if section == "source":
            return {**self.source.evidence(), "server_info": SERVER_INFO, "version": __version__}
        if section == "quota":
            refresh = args.get("refresh")
            if refresh is not False:
                options = {"on_probe": on_quota_probe}
                if before_probe is not None:
                    options["before_probe"] = before_probe
                if refresh is True:
                    if provider is None:
                        with self._policy_read() as (snapshot, _):
                            policy = snapshot.document
                        self.quotas.refresh_many(policy, **options)
                    else:
                        with self._policy_read() as (snapshot, _):
                            self.quotas.check_route(snapshot.document, provider)
                        self.quotas.refresh(provider, **options)
                else:
                    # Default (refresh omitted): automatically refresh any stale or
                    # unobserved subscription provider without stalling behind an in-flight probe.
                    with self._policy_read() as (snapshot, db):
                        policy = snapshot.document
                        if provider is not None:
                            self.quotas.check_route(policy, provider)
                        due = self.quotas.stale_providers(policy, (provider,) if provider is not None else None, db=db)
                    if due:
                        if provider is not None:
                            self.quotas.refresh(provider, nonblocking=True, **options)
                        else:
                            self.quotas.refresh_many(policy, due, nonblocking=True, **options)
            quotas, _, tasks = self._quota_view(provider, strict=provider is not None, include_tasks=True,
                                                caller=caller, scheduling_caller=scheduling_caller,
                                                model=args.get("caller_model"))
            return {"quotas": quotas, **tasks}
        if section == "policy":
            view = args.get("view", "full")
            capacity_caller = scheduling_caller() if scheduling_caller is not None else None
            with self._policy_read() as (snapshot, db):
                usage = self._usage(db, snapshot.document, (provider,) if provider else None)
                capacity = (self._capacity_view(db, snapshot.document,
                                                providers=(provider,) if provider else snapshot.document.permissions,
                                                caller=capacity_caller)
                            if snapshot.document.concurrency is not None else None)
                from chancery.agents.api_channels import channel_projection
                from chancery.usage.pricing import Pricing

                state_root = getattr(self.tasks.state, "root", None)
                pricing = (
                    Pricing.for_state_root(state_root, preferences=snapshot.document.pricing)
                    if state_root is not None else Pricing(preferences=snapshot.document.pricing)
                )
                ch_scope = (provider,) if provider else None
                api_ch_view = channel_projection(db, snapshot.document, providers=ch_scope, pricing=pricing, probe_cc_switch=True)
            report = policy_report(snapshot, binding=self.binding, provider=provider, view=view)
            if capacity is not None:
                report["concurrency"] = capacity
            if api_ch_view:
                report["api_channels"] = api_ch_view
            # Preserve sparse policy usage. Unbudgeted estimates belong to the quota view.
            recent = {}
            for name in report["permissions"]:
                fields = {key: value for key, value in usage.get(name, {}).items() if key != "usage_cost"}
                if fields:
                    recent[name] = fields
            if recent:
                report["recent_usage"] = recent
            if view == "full":
                return {"state_root_id": self._root_id(), **report}
            quotas = self.quotas.read(snapshot.document, usage, (provider,) if provider else QUOTA_PROVIDERS)
            if observed := {name: quota for name, quota in quotas.items() if quota["observed_at"] is not None}:
                report["quotas"] = observed
            if provider in (None, "codex") and (hint := self.quotas.legacy_hint(snapshot.document)):
                report["quota_hint"] = hint
            return report
        if section == "agents":
            if provider and (provider not in self.routes or provider not in ADAPTED_EXECUTORS):
                raise ToolError("provider_unavailable", "This registration has no route for the provider.",
                                provider=provider, reason="route_not_configured")
            if args.get("refresh") is not False:
                self._refresh_versions(provider)
            admission, inventory, usage = self._admission_view(
                include_success=True, include_usage=provider is None, provider=provider, scheduling_caller=scheduling_caller,
            )
            selection, table, report = self._candidate_view(
                caller, admission, inventory, provider=provider, agents_page=True, refresh=args.get("refresh"),
                on_catalog_probe=on_catalog_probe if provider and args.get("refresh") is not False else None,
                on_quota_probe=on_quota_probe, usage=usage, before_probe=before_probe,
            )
            facts = selection["route_facts"]
            if any(fact.get("program_reason") in PROGRAM_FAILURES for fact in facts.values()):
                report["next_step"] = "Rerun chancery setup to refresh unavailable program paths."
            snapshot, capacity, error = admission
            report["candidate_scope"] = selection["candidate_scope"]
            report["scope"] = "single_provider" if provider else "current_connection"
            report["route_facts"] = facts
            if provider:
                report["provider"] = provider
                report["subject"] = facts[provider]["subject"]
                try:
                    quotas, hint, _ = self._quota_view(provider)
                except ToolError:
                    pass
                else:
                    if provider in quotas:
                        report["quota"] = quota_summary(quotas[provider], grouped=provider == "agy",
                                                        group=facts.get(provider, {}).get("quota_group"))
                    if hint:
                        report["quota_hint"] = hint
                if "refresh" in args and provider not in report["catalogs"]:
                    catalog = {"status": "unavailable", "reason": "route_not_configured"}
                    report["catalogs"][provider] = {**catalog, **_catalog_refresh_fields(provider, catalog)}
            else:
                if snapshot is not None and table.get("rows"):
                    with self._policy_read() as (current, db):
                        self._attach_pacing_and_budget(table, current, db, usage)
                table = {"scope": "current_connection", **table, "read": {"tool": "list_delegates", "arguments": {}}}
                report = {"delegates": table, **report}
            if error:
                report["policy_error"] = error
            else:
                view = policy_report(snapshot, binding=self.binding, provider=provider, view="summary")
                report["concurrency"] = capacity
                report["delegation"] = view["delegation"]
                report["defaults"] = view["defaults"]
                report["policy_revision"] = snapshot.revision
                if snapshot.overrides:
                    report["active_overrides"] = view["active_overrides"]
            diagnostics = self._diagnostics(caller)
            diagnostics.extend(model_configuration_hint(name, fact.get("missing_fields"), fact.get("program_reason"))
                               for name, fact in facts.items() if fact.get("default_reason") == MODEL_CONFIGURATION_UNKNOWN)
            if snapshot is not None:
                diagnostics.extend(snapshot.document.diagnostics)
            return {**report, "diagnostics": diagnostics}
        names = (provider,) if provider else tuple(
            name for name in self.routes if name != "claude"
        )
        if section == "installation":
            self._refresh_versions(provider)
        providers = {name: self._provider_status(name) for name in names}
        evidence_scope = "Installation only. Native evidence is required for login, model availability, and actual execution."
        if section == "installation":
            command = shutil.which("chancery")
            return {
                "providers": providers,
                "boundary": evidence_scope,
                "client_installation": client_installation(),
                "host_cli": {name: shutil.which(name) for name in ("codex", "claude", "agy")},
                "installation_command": {"command": command or sys.argv[0],
                                         "source": "PATH" if command else "running_command"},
            }

        admission, inventory, usage = self._admission_view(include_usage=True, provider=provider,
                                                           scheduling_caller=scheduling_caller)
        snapshot, capacity, policy_error = admission
        concurrency = self.tasks.concurrency() | capacity
        source = self._source_summary()
        codex = self.settings["codex_desktop_notify"]
        codex_disabled = codex_desktop_reason(self.settings)
        codex_enabled = codex_disabled is None
        claude = self.settings["claude_hook_wake"]
        selection = self.selection(caller, admission=admission, inventory=inventory, usage=usage)
        diagnostics = self._diagnostics(caller)
        if snapshot is not None:
            diagnostics.extend(snapshot.document.diagnostics)
        facts = selection["route_facts"]
        diagnostics.extend(model_configuration_hint(name, fact.get("missing_fields"), fact.get("program_reason"))
                           for name, fact in facts.items() if fact.get("default_reason") == MODEL_CONFIGURATION_UNKNOWN)
        if any(fact.get("program_reason") in PROGRAM_FAILURES for fact in facts.values()):
            diagnostics.append("A configured agent program is unavailable. Rerun chancery setup to refresh its path.")
        return {
            "connection_id": self.audit.connection_id,
            "server_version": __version__,
            "source_sha256": source["source_set_sha256"],
            "source_identity_complete": not source["untracked_loaded_modules"],
            "providers": providers,
            "state_root_id": self._root_id(),
            **({"active_overrides": list(snapshot.overrides)} if snapshot and snapshot.overrides else {}),
            **selection,
            **({"policy_error": policy_error} if policy_error else {}),
            **({"agent_diagnostics": diagnostics} if diagnostics else {}),
            "concurrency": concurrency,
            "queues": self.queues(),
            "wait": {"tool": "wait", "default_seconds": 25, "maximum_seconds": 25,
                     "supports_mixed_tasks": True},
            "notifications": {
                "enabled": codex_enabled or claude,
                "codex_desktop": {"configured": codex, "enabled": codex_enabled, "ceiling_bytes": CODEX_CEILING_BYTES,
                                  **({"reason": codex_disabled} if codex_disabled == "callee_subprocess" else {})},
                "claude_hook": {"configured": claude, "enabled": claude, "ceiling_bytes": CLAUDE_CEILING_BYTES},
                "fallback": "wait",
            },
            "boundary": evidence_scope,
        }
