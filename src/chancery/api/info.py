"""Readiness, installation, and source evidence for the current server."""

from pathlib import Path
import shutil
import stat
import sys
from threading import Lock

from chancery import __version__
from chancery.agents import PROBE_REASONS, public_inventory, read_inventory, route_rows, select_candidates
from chancery.agents.catalog import catalog_read, configuration_repair, observation_stale, public_catalog
from chancery.agents.probe import codex_app_server_status
from chancery.agents.routes import (
    DISPLAY_NAMES, kimi_home_diagnostic, path_failure, program_file_identity, resolve_codex_app_server, resolve_routes,
)
from chancery.common import ToolError
from chancery.features import agy_enabled
from chancery.hosts import CLAUDE_CEILING_BYTES, CODEX_CEILING_BYTES
from chancery.native import provider_status
from chancery.policy.presentation import capacity_counts, policy_report
from chancery.policy.selection import RouteBinding, resolve_permissions, resolve_selection
from chancery.policy.store import policy_read, policy_snapshot
from chancery.state.v026_store import admissions

from .instructions import MODEL_CONFIGURATION_UNKNOWN, PROGRAM_FAILURES, model_configuration_hint

SERVER_INFO = {"name": "agent-chancery", "version": __version__}
DELEGATE_NAMES = {name.casefold(): provider for provider, display in DISPLAY_NAMES.items()
                  for name in (provider, display)}
DELEGATE_NAMES.update({
    "claude-code": "claude", "kimi-code": "kimi", "deepseek-harness": "dsh",
    "openai codex": "codex", "antigravity cli": "agy",
})
UNKNOWN_CATALOG_REASONS = {"native_catalog_not_requested", "native_catalog_requires_session"}


def _candidate_evidence(fact):
    return {key: fact[key] for key in ("blocker", "default_reason", "program_reason", "catalog_evidence") if key in fact}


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
        self.audit = audit
        self.queues = queues
        self.routes = settings.get("agent_routes") or resolve_routes(settings)
        self.programs = settings.get("agent_programs", {})
        self.observations = settings.get("agent_observations")
        self.binding = settings.get("policy_binding") or RouteBinding.from_settings(settings)
        self._codex_menus = {}
        self._catalog_lock = Lock()
        self.settings["codex_catalog_lookup"] = self._codex_observation

    def _admission_view(self, *, include_success=False):
        state = self.tasks.state
        connection = self.audit.connection_id if self.observations is not None else None
        try:
            with policy_read(state) as (snapshot, db):
                capacity = admissions.capacity(db, limit=snapshot.document.max_active)
                inventory = read_inventory(state, db=db, include_success=include_success, success_connection=connection)
                return (snapshot, capacity_counts(capacity), None), inventory
        except ToolError as exc:
            inventory = read_inventory(state, include_success=include_success, success_connection=connection)
            return (None, {}, exc.body()), inventory

    def selection(self, caller, *, admission=None, inventory=None):
        """Read the candidate snapshot for this connection without launching a provider."""
        if admission is None:
            admission, inventory = self._admission_view()
        selection, _, _ = self._candidate_view(caller, admission, inventory)
        return selection

    def _candidate_view(self, caller, admission, inventory, *, provider=None, agents_page=False):
        routes = {name: route for name, route in self.routes.items()
                  if (provider is None or provider == name) and (name != "agy" or agy_enabled())}
        observed = {}
        if self.observations is not None:
            observed = {name: self.observations.get(route, include_stale=True) for name, route in routes.items()
                        if name != "claude"}
        fresh = {name: item for name, item in observed.items() if item is not None and not observation_stale(item)}
        routed = () if inventory is None else tuple(
            route_rows(inventory, routes, caller.family, self.programs, self.observations, observed=fresh)
        )
        base = select_candidates(inventory, routes, caller.family, routed=routed)
        entries = {name: (entry, reason) for name, entry, _, reason in routed}
        snapshot, _, _ = admission
        policy = snapshot.document if snapshot is not None else None
        facts, unavailable, catalogs = {}, {}, {}
        for name, route in routes.items():
            entry, ranking = entries.get(name, (None, None))
            if name == "claude":
                facts[name] = {"default_dispatch": False, "reason": "caller_only", "blocker": "caller_only"}
            else:
                program_reason = ranking if ranking != "same_family" else None
                observation, fact = self._route_admission(
                    route, caller, admission, program_reason, observed.get(name), fresh.get(name), query=provider == name,
                )
                facts[name] = fact
                if entry is None:
                    fact.update(inventory_entry_present=False, default_dispatch=False)
                catalog = public_catalog(
                    name, observation, policy=policy, binding=self.binding,
                    unavailable=fact.get("blocker"), program_reason=fact.get("program_reason"),
                    include_combinations=agents_page or (
                        not fact["default_dispatch"] and fact.get("missing_fields") != ["service_tier"]
                    ),
                )
                fact["catalog_status"] = catalog["status"]
                if reason := catalog.get("reason"):
                    fact["catalog_reason"] = reason
                if native := catalog.get("observation"):
                    fact["catalog_evidence"] = native
                catalogs[name] = catalog
            if reason := facts[name].get("reason"):
                unavailable[name] = reason
        candidates = [] if base is None else [row for row in base["candidates"] if row["family"] not in unavailable]
        selection = {"candidates": candidates, "unavailable": unavailable, "inventory_present": inventory is not None,
                     "candidate_scope": "default_dispatch", "route_facts": facts}
        table = self._delegate_table(selection, catalogs)
        selection["candidate_checks"] = [row for row in table["rows"] if row["basis"] != "default_dispatch"]
        report = None
        if agents_page:
            report = public_inventory(inventory, routes, caller.family, self.tasks.state.state_root_id,
                                      codex_app_server=resolve_codex_app_server(), routed=routed)
            report["catalogs"] = catalogs
            for entry in report["entries"]:
                family = entry["family"]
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
            stale_catalog = evidence.get("catalog_evidence", {}).get("stale")
            if stale_catalog:
                limitations.append("native_observation_expired")
            if combination is not None and combination.get("reason"):
                limitations.append(combination["reason"])
            if not selection["inventory_present"]:
                limitations.append("inventory_not_available")
            elif fact.get("inventory_entry_present") is False:
                limitations.append("inventory_entry_not_available")
            catalog_reason = catalog.get("reason")
            if not stale_catalog and catalog_reason and (candidate is None or catalog_reason not in UNKNOWN_CATALOG_REASONS):
                limitations.append(catalog_reason)

            row = {"provider": provider, "basis": basis, "limitations": list(dict.fromkeys(limitations)),
                   "work_scope": None, "deliverable": None, **evidence}
            if combination is not None:
                row["combination"] = {key: combination[key] for key in ("dispatch", "selectable", "availability")}
                row["combination"]["evidence"] = {key: catalog[key] for key in ("observed_at", "source")}
            if (candidate is None or catalog.get("status") == "stale"
                    or (catalog_reason and catalog_reason not in UNKNOWN_CATALOG_REASONS)):
                row["read"] = catalog_read(provider)
            row.update(missing)
            rows.append(row)
        return {"rows": rows, "excluded": excluded, "candidate_scope": selection["candidate_scope"],
                "inventory_present": selection["inventory_present"]}

    def list_delegates(self, args, *, caller):
        admission, inventory = self._admission_view()
        _, table, _ = self._candidate_view(caller, admission, inventory)
        requested = args.get("requested_name")
        return {"scope": "current_connection",
                **({"requested": self._requested_delegate(requested, table)} if requested is not None else {}),
                **table}

    @staticmethod
    def _requested_delegate(name, table):
        provider = DELEGATE_NAMES.get(" ".join(name.casefold().split()))
        result = {"name": name}
        if provider is None:
            return {**result, "status": "unavailable", "reason": "unknown_delegate"}
        if provider == "agy" and not agy_enabled():
            return {**result, "status": "unavailable", "reason": "provider_disabled_in_release"}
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

    @staticmethod
    def _admission_blocker(provider, caller, admission):
        _, capacity, error = admission
        if caller.source == "conflict":
            return "caller_identity_conflict"
        if caller.family == provider:
            return "same_family"
        if error is not None:
            return error["reason"]
        if capacity.get("available") == 0:
            return "capacity_reached"
        return None

    def _route_admission(self, route, caller, admission, program_reason, observation, fresh, *, query=False):
        provider = route.family
        snapshot, _, _ = admission
        blocker = self._admission_blocker(provider, caller, admission)
        policy = snapshot.document if snapshot is not None else None
        if blocker is None:
            blocker = self._provider_policy_blocker(policy, provider)
        program_reason = program_reason or PROBE_REASONS.get(path_failure(route.path))
        if provider == "codex":
            workspace = self.settings.get("codex_catalog_workspace")
            observation = self._codex_observation(
                route, query=query and blocker is None and program_reason is None, workspace=workspace,
            )
            fresh = observation if observation is not None and not observation_stale(observation) else None
        if program_reason is None and fresh is not None and fresh.auth == "auth_required":
            program_reason = "auth_required"

        details = {}
        default_reason = None
        if blocker is None:
            try:
                resolve_selection(policy, provider, binding=self.binding, observation=fresh)
            except ToolError as exc:
                default_reason = exc.details.get("reason", exc.code)
                if missing := exc.details.get("missing_fields"):
                    details.update(missing_fields=missing, selected=exc.details["selected"],
                                   repair=configuration_repair(provider, missing))
        reason = blocker or default_reason or program_reason
        return observation, {"default_dispatch": reason is None,
                             **({"reason": reason} if reason else {}),
                             **({"blocker": blocker} if blocker else {}),
                             **({"default_reason": default_reason} if default_reason else {}),
                             **({"program_reason": program_reason} if program_reason else {}),
                             **details}

    def _provider_policy_blocker(self, policy, provider):
        try:
            resolve_permissions(policy, provider, self.binding)
        except ToolError as exc:
            return exc.details.get("reason", exc.code)
        if any(rule.matches(provider, None, None) for rule in policy.deny):
            return "denied_by_policy"
        if policy.allow is not None and not any(rule.provider == provider for rule in policy.allow):
            return "not_in_allowlist"
        return None

    def _codex_observation(self, route, *, query=False, workspace=None, program=None):
        if route.path is None or (not query and not self._codex_menus):
            return None
        from chancery.native.codex.connection import app_server_argv, child_environment

        workspace = Path.cwd() if workspace is None else Path(workspace)
        env = child_environment(route.home)
        argv = app_server_argv(route.path, resolve_codex_app_server(cwd=workspace, env=env))
        identity = program_file_identity(argv[0])
        if program is not None and (identity is None or program != (argv[0], identity)):
            return None
        key = route.entry_id, route.path, workspace, tuple(argv), identity
        if not query:
            # Admission may hold the policy and state transaction. A catalog
            # lookup there may only read the published, in-memory observation.
            return self._codex_menus.get(key)
        with self._catalog_lock:
            previous = self._codex_menus.get(key)
            if previous is not None and not observation_stale(previous) and previous.catalog_status != "unverified":
                return previous
            if identity is None:
                return None
            from chancery.agents.codex_catalog import read_codex_catalog

            observed = read_codex_catalog(argv, str(workspace), env)
            if program_file_identity(argv[0]) != identity:
                return None
            self._codex_menus = {scope: saved for scope, saved in self._codex_menus.items()
                                 if not observation_stale(saved)} | {key: observed}
            return observed

    def _provider_status(self, provider):
        startup = self.programs.get(provider)
        if provider != "agy":
            return provider_status(provider, self.settings, startup_observation=startup)
        route = self.routes.get(provider)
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
            "limitations": ["Account, model catalog and execution require native session evidence."],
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

    def call(self, args, *, caller):
        section = args.get("section")
        provider = args.get("provider")
        if section == "calls":
            return self.audit.page(provider, args.get("cursor"), args.get("limit", 20))
        if section == "source":
            return {**self.source.evidence(), "server_info": SERVER_INFO, "version": __version__}
        if section == "policy":
            snapshot = policy_snapshot(self.tasks.state)
            return {"state_root_id": self.tasks.state.state_root_id,
                    **policy_report(snapshot, binding=self.binding, provider=provider)}
        if section == "agents":
            admission, inventory = self._admission_view(include_success=True)
            selection, table, report = self._candidate_view(
                caller, admission, inventory, provider=provider, agents_page=True,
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
            else:
                table = {"scope": "current_connection", **table, "read": {"tool": "list_delegates", "arguments": {}}}
                report = {"delegates": table, **report}
            if error:
                report["policy_error"] = error
            else:
                view = policy_report(snapshot, binding=self.binding, provider=provider)
                report["concurrency"] = capacity
                report["delegation"] = view["delegation"]
                report["defaults"] = view["defaults"]
                report["policy_revision"] = snapshot.revision
            diagnostics = self._diagnostics(caller)
            diagnostics.extend(model_configuration_hint(name, fact.get("missing_fields"), fact.get("program_reason"))
                               for name, fact in facts.items() if fact.get("default_reason") == MODEL_CONFIGURATION_UNKNOWN)
            if snapshot is not None:
                diagnostics.extend(snapshot.document.diagnostics)
            return {**report, "diagnostics": diagnostics}
        names = (provider,) if provider else tuple(
            name for name, route in self.routes.items()
            if name != "claude" and (name != "agy" or route.path is not None)
        )
        providers = {name: self._provider_status(name) for name in names}
        if "codex" in providers:
            app_server = codex_app_server_status(state=self.tasks.state, route=self.routes["codex"])
            if app_server["mode"] == "cli":
                app_server["message"] = ("New Codex delegation threads will appear in the Codex App sidebar. "
                                         "Install codex-app-server to keep them out of the default sidebar.")
            providers["codex"]["app_server"] = app_server
        evidence_scope = "Installation only. Native evidence is required for login, model availability, and actual execution."
        if section == "installation":
            command = shutil.which("chancery")
            return {
                "providers": providers,
                "boundary": evidence_scope,
                "client_installation": client_installation(),
                "host_cli": {name: shutil.which(name) for name in ("codex", "claude")},
                "installation_command": {"command": command or sys.argv[0],
                                         "source": "PATH" if command else "running_command"},
            }

        admission, inventory = self._admission_view()
        snapshot, capacity, policy_error = admission
        concurrency = self.tasks.concurrency() | capacity
        source = self.source.evidence()
        codex = self.settings["codex_desktop_notify"]
        claude = self.settings["claude_hook_wake"]
        selection = self.selection(caller, admission=admission, inventory=inventory)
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
            "state_root_id": self.tasks.state.state_root_id,
            **selection,
            **({"policy_error": policy_error} if policy_error else {}),
            **({"agent_diagnostics": diagnostics} if diagnostics else {}),
            "concurrency": concurrency,
            "queues": self.queues(),
            "wait": {"tool": "wait", "default_seconds": 25, "maximum_seconds": 25,
                     "supports_mixed_tasks": True},
            "notifications": {
                "enabled": codex or claude,
                "codex_desktop": {"configured": codex, "enabled": codex, "ceiling_bytes": CODEX_CEILING_BYTES},
                "claude_hook": {"configured": claude, "enabled": claude, "ceiling_bytes": CLAUDE_CEILING_BYTES},
                "fallback": "wait",
            },
            "boundary": evidence_scope,
        }
