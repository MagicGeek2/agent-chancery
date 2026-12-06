"""Readiness, installation, and source evidence for the current server."""

from dataclasses import replace
from functools import partial
from pathlib import Path
import shutil
import stat
import sys
from threading import Lock
from time import monotonic

from chancery import __version__
from chancery.agents import (
    PROBE_REASONS, _cutoff, _expired, public_inventory, read_catalog_effectiveness, read_inventory, route_rows,
    select_candidates,
)
from chancery.agents.catalog import (
    ModelCombination, NativeObservation, catalog_read, configuration_repair, observation_stale, public_catalog,
    with_newer_auth,
)
from chancery.agents.probe import (
    AGY_ADMISSION_MENU_SECONDS, AGY_AUTH_SECONDS, AGY_MENU_SECONDS, AgyProbes, codex_app_server_status, match_agy_catalog,
)
from chancery.agents.routes import (
    DISPLAY_NAMES, kimi_home_diagnostic, path_failure, program_file_identity, resolve_codex_app_server, resolve_routes,
)
from chancery.common import ToolError
from chancery.hosts import CLAUDE_CEILING_BYTES, CODEX_CEILING_BYTES
from chancery.hosts.broker import codex_desktop_reason
from chancery.native import provider_status
from chancery.policy.presentation import capacity_counts, policy_report, posture_fields
from chancery.policy.selection import RouteBinding, check_provider_delegation, resolve_permissions, resolve_selection
from chancery.policy.store import policy_read
from chancery.state.v026_store import admissions
from chancery.tasks.projection import read_agy_working_mode
from chancery.usage.recent import recent_provider_usage

from .instructions import MODEL_CONFIGURATION_UNKNOWN, PROGRAM_FAILURES, model_configuration_hint

SERVER_INFO = {"name": "agent-chancery", "version": __version__}
DELEGATE_NAMES = {name.casefold(): provider for provider, display in DISPLAY_NAMES.items()
                  for name in (provider, display)}
DELEGATE_NAMES.update({
    "claude-code": "claude", "kimi-code": "kimi", "deepseek-harness": "dsh",
    "openai codex": "codex", "antigravity cli": "agy",
})
UNKNOWN_CATALOG_REASONS = {"native_catalog_not_requested", "native_catalog_requires_session"}
CODEX_CATALOG_FAILURE_SECONDS = 30
CODEX_QUOTA_SECONDS = 5 * 60


def _candidate_evidence(fact):
    return {key: fact[key] for key in ("blocker", "default_reason", "program_reason", "catalog_evidence") if key in fact}


def _catalog_refresh_fields(provider, catalog):
    native = catalog.get("observation") or {}
    menu = catalog.get("cli_menu") or {}
    failure = menu.get("last_failure_reason")
    reason = native.get("reason")
    if reason == "auth_required" or native.get("status") in {"unverified", "unsupported"}:
        if reason != "agy_acp_combination_unverified":
            failure = failure or reason
    stamp = catalog.get("observed_at") or (menu.get("auth") or {}).get("observed_at")
    return {"observed_at": stamp, "stale": _expired(stamp, _cutoff()), "last_failure_reason": failure,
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
        self.audit = audit
        self.queues = queues
        self.routes = settings.get("agent_routes") or resolve_routes(settings, include_agy=True)
        self.programs = settings.get("agent_programs", {})
        self.observations = settings.get("agent_observations")
        self.binding = settings.get("policy_binding") or RouteBinding.from_settings(settings)
        self._codex_menus = {}
        self._codex_failures = {}
        self._codex_quota = None
        self._codex_quota_attempt = None
        self._catalog_lock = Lock()
        if self.observations is not None:
            self.observations.agy_auth_lookup = self._agy_auth_observation
        self.settings["agy_working_mode_lookup"] = partial(read_agy_working_mode, tasks.state)
        self.settings["agy_catalog_lookup"] = self._agy_catalog
        self.settings["agy_catalog_merge"] = self._combine_agy_observation
        self.settings["codex_catalog_lookup"] = self._codex_observation

    def _admission_view(self, *, include_success=False, include_usage=False):
        state = self.tasks.state
        connection = self.audit.connection_id if self.observations is not None else None
        try:
            with policy_read(state) as (snapshot, db):
                capacity = admissions.capacity(db, limit=snapshot.document.max_active)
                inventory = read_inventory(state, db=db, include_success=include_success, success_connection=connection)
                usage = recent_provider_usage(db) if include_usage else {}
                return (snapshot, capacity_counts(capacity), None), inventory, usage
        except ToolError as exc:
            with state.read() as db:
                inventory = read_inventory(state, db=db, include_success=include_success, success_connection=connection)
                usage = recent_provider_usage(db) if include_usage else {}
            return (None, {}, exc.body()), inventory, usage

    def selection(self, caller, *, admission=None, inventory=None):
        """Read the candidate snapshot for this connection without launching a provider."""
        if admission is None:
            admission, inventory, _ = self._admission_view()
        selection, _, _ = self._candidate_view(caller, admission, inventory)
        return selection

    def _candidate_view(self, caller, admission, inventory, *, provider=None, agents_page=False, refresh=None,
                        on_catalog_probe=None):
        routes = {name: route for name, route in self.routes.items()
                  if provider is None or provider == name}
        agy_menu, agy_cli = None, None
        snapshot, _, _ = admission
        policy = snapshot.document if snapshot is not None else None
        if (agy := routes.get("agy")) is not None and path_failure(agy.path) is None:
            eligible = (self._admission_blocker("agy", caller, admission) is None
                        and self._provider_policy_blocker(policy, "agy") is None)
            if eligible or refresh is False:
                query = provider == "agy" and refresh is not False
                agy_menu, agy_cli = self._agy_catalog(
                    agy, query=query, authenticate=query, force=refresh is True, include_stale=refresh is False,
                    on_catalog_probe=on_catalog_probe if query else None,
                )
        observed = {}
        if self.observations is not None:
            observed = {name: self.observations.get(route, include_stale=True) for name, route in routes.items()
                        if name != "claude"}
        if agy_menu is not None:
            observed["agy"] = self._combine_agy_observation(observed.get("agy"), agy_menu)
        fresh = {name: item for name, item in observed.items() if item is not None and not observation_stale(item)}
        routed = () if inventory is None else tuple(
            route_rows(inventory, routes, caller.family, self.programs, self.observations, observed=fresh)
        )
        base = select_candidates(inventory, routes, caller.family, routed=routed)
        entries = {name: (entry, reason) for name, entry, _, reason in routed}
        facts, unavailable, catalogs = {}, {}, {}
        for name, route in routes.items():
            entry, ranking = entries.get(name, (None, None))
            if name == "claude":
                facts[name] = {"default_dispatch": False, "reason": "caller_only", "blocker": "caller_only"}
            else:
                program_reason = ranking if ranking != "same_family" else None
                observation, fact = self._route_admission(
                    route, caller, admission, program_reason, observed.get(name), fresh.get(name),
                    query=provider == name and refresh is not False, force=refresh is True,
                    on_catalog_probe=on_catalog_probe,
                )
                effectiveness = None
                if agents_page and observation is not None:
                    with self.tasks.state.read() as db:
                        effectiveness = read_catalog_effectiveness(
                            db, route, observation, connection_id=self.audit.connection_id, route_id=self.binding.route_id,
                        )
                facts[name] = fact
                if entry is None:
                    fact.update(inventory_entry_present=False, default_dispatch=False)
                catalog = public_catalog(
                    name, observation, policy=policy, binding=self.binding,
                    unavailable=fact.get("blocker"), program_reason=fact.get("program_reason"),
                    effectiveness=effectiveness,
                    include_combinations=agents_page or (
                        not fact["default_dispatch"] and fact.get("missing_fields") != ["service_tier"]
                    ),
                )
                if name == "agy" and agy_cli is not None and agents_page:
                    catalog["cli_menu"] = self._agy_catalog_view(agy_cli, policy, fact, observation)
                if name == provider and refresh is not None:
                    catalog.update(_catalog_refresh_fields(name, catalog))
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
        admission, inventory, usage = self._admission_view(include_usage=True)
        _, table, _ = self._candidate_view(caller, admission, inventory)
        snapshot, _, _ = admission
        posture = snapshot.document.posture if snapshot is not None else {}
        for row in (*table["rows"], *table["excluded"]):
            provider = row["provider"]
            if "reason" in row and (row["reason"] in {"caller_only", "same_family"} or snapshot is None
                                    or self._provider_policy_blocker(snapshot.document, provider) is not None):
                continue
            if provider in posture:
                row["posture"] = posture_fields(posture[provider])
            if provider in usage:
                row["recent_usage"] = usage[provider]
        if hint := self._codex_quota_hint():
            table["quota_hint"] = hint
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

    def _route_admission(self, route, caller, admission, program_reason, observation, fresh, *, query=False, force=False,
                        on_catalog_probe=None):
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
                route, query=query and blocker is None and program_reason is None, workspace=workspace, force=force,
                on_catalog_probe=on_catalog_probe,
            )
            fresh = observation if observation is not None and not observation_stale(observation) else None
        if program_reason in (None, "probe_pending") and fresh is not None and fresh.auth == "auth_required":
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
                     on_catalog_probe=None):
        """A cache read never acquires a probe lock or starts a native process."""
        if query and path_failure(route.path) is not None:
            return None, None
        probes = AgyProbes(self.tasks.state, route, cwd=workspace)
        if probes.identity is None:
            return None, None
        model_cache = probes.read("menu")
        attempts = []
        on_probe = attempts.append if on_catalog_probe is not None else None
        try:
            if query and (authenticate or not self._agy_menu_evidence(model_cache)):
                timeout = AGY_MENU_SECONDS if authenticate else AGY_ADMISSION_MENU_SECONDS
                model_cache = probes.run("menu", timeout=timeout, force=force, on_probe=on_probe)
            auth_cache = (probes.run("auth", timeout=AGY_AUTH_SECONDS, force=force, on_probe=on_probe)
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

    def _agy_catalog_view(self, menu, policy, fact, observation):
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
                except ToolError:
                    item.pop("dispatch", None)
                    item.pop("combination_dispatch", None)
            items.append(item)
        return {**menu, "items": items}

    def _codex_observation(self, route, *, query=False, workspace=None, program=None, force=False, on_catalog_probe=None):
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
            if (not force and previous is not None and not observation_stale(previous)
                    and previous.catalog_status != "unverified"):
                return previous
            if identity is None:
                return None
            program_key = route.home, identity
            now = monotonic()
            if not force and (failure := self._codex_failures.get(program_key)) and now < failure[0]:
                return failure[1]
            from chancery.agents.codex_catalog import read_codex_catalog

            quota_key = route.entry_id, identity
            last_attempt = self._codex_quota_attempt
            check_quota = (last_attempt is None or last_attempt[0] != quota_key
                           or now - last_attempt[1] >= CODEX_QUOTA_SECONDS)
            observed = None
            try:
                if check_quota:
                    observed = read_codex_catalog(argv, str(workspace), env)
                else:
                    observed = read_codex_catalog(argv, str(workspace), env, read_quota=False)
            finally:
                if on_catalog_probe is not None:
                    if observed is None:
                        on_catalog_probe(None, None)
                    elif (observed.catalog_status == "observed" and not observed.combinations
                          and observed.catalog_reason is None):
                        on_catalog_probe("unverified", "native_catalog_empty")
                    else:
                        on_catalog_probe(observed.catalog_status, observed.catalog_reason)
            if program_file_identity(argv[0]) != identity:
                return None
            if check_quota and observed.catalog_status == "observed":
                checked_at = monotonic()
                self._codex_quota_attempt = quota_key, checked_at
                if observed.quota_hint is not None:
                    self._codex_quota = route.entry_id, checked_at, observed.quota_hint
            self._codex_menus = {scope: saved for scope, saved in self._codex_menus.items()
                                 if not observation_stale(saved)} | {key: observed}
            self._codex_failures = {scope: failure for scope, failure in self._codex_failures.items()
                                    if failure[0] > now and scope != program_key}
            if observed.catalog_status == "unverified":
                self._codex_failures[program_key] = monotonic() + CODEX_CATALOG_FAILURE_SECONDS, observed
            return observed

    def _codex_quota_hint(self):
        cached = self._codex_quota
        route = self.routes.get("codex")
        if cached is None or route is None or cached[0] != route.entry_id:
            return None
        _, observed_at, hint = cached
        return {**hint, "stale": monotonic() - observed_at >= CODEX_QUOTA_SECONDS}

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

    def call(self, args, *, caller, on_catalog_probe=None):
        section = args.get("section")
        provider = args.get("provider")
        if section == "calls":
            return self.audit.page(provider, args.get("cursor"), args.get("limit", 20))
        if section == "source":
            return {**self.source.evidence(), "server_info": SERVER_INFO, "version": __version__}
        if section == "policy":
            view = args.get("view", "full")
            with policy_read(self.tasks.state) as (snapshot, db):
                usage = recent_provider_usage(db)
            report = policy_report(snapshot, binding=self.binding, provider=provider, view=view)
            if recent := {name: usage[name] for name in report["permissions"] if name in usage}:
                report["recent_usage"] = recent
            if view == "full":
                return {"state_root_id": self.tasks.state.state_root_id, **report}
            if provider in (None, "codex") and (hint := self._codex_quota_hint()):
                report["quota_hint"] = hint
            return report
        if section == "agents":
            admission, inventory, _ = self._admission_view(include_success=True)
            selection, table, report = self._candidate_view(
                caller, admission, inventory, provider=provider, agents_page=True, refresh=args.get("refresh"),
                on_catalog_probe=on_catalog_probe if provider and args.get("refresh") is not False else None,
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
                if provider == "codex" and (hint := self._codex_quota_hint()):
                    report["quota_hint"] = hint
                if "refresh" in args and provider not in report["catalogs"]:
                    catalog = {"status": "unavailable", "reason": "route_not_configured"}
                    report["catalogs"][provider] = {**catalog, **_catalog_refresh_fields(provider, catalog)}
            else:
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
            diagnostics = self._diagnostics(caller)
            diagnostics.extend(model_configuration_hint(name, fact.get("missing_fields"), fact.get("program_reason"))
                               for name, fact in facts.items() if fact.get("default_reason") == MODEL_CONFIGURATION_UNKNOWN)
            if snapshot is not None:
                diagnostics.extend(snapshot.document.diagnostics)
            return {**report, "diagnostics": diagnostics}
        names = (provider,) if provider else tuple(
            name for name in self.routes if name != "claude"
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
                "host_cli": {name: shutil.which(name) for name in ("codex", "claude", "agy")},
                "installation_command": {"command": command or sys.argv[0],
                                         "source": "PATH" if command else "running_command"},
            }

        admission, inventory, _ = self._admission_view()
        snapshot, capacity, policy_error = admission
        concurrency = self.tasks.concurrency() | capacity
        source = self.source.evidence()
        codex = self.settings["codex_desktop_notify"]
        codex_disabled = codex_desktop_reason(self.settings)
        codex_enabled = codex_disabled is None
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
                "enabled": codex_enabled or claude,
                "codex_desktop": {"configured": codex, "enabled": codex_enabled, "ceiling_bytes": CODEX_CEILING_BYTES,
                                  **({"reason": codex_disabled} if codex_disabled == "callee_subprocess" else {})},
                "claude_hook": {"configured": claude, "enabled": claude, "ceiling_bytes": CLAUDE_CEILING_BYTES},
                "fallback": "wait",
            },
            "boundary": evidence_scope,
        }
