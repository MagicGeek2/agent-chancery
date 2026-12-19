"""Attach to ACP sessions using the native rules for each provider."""

from __future__ import annotations

import os
import shutil
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from chancery.providers import ADAPTED_EXECUTORS, EXECUTOR_PROVIDERS
from chancery.agents.models import is_wire_model_id, model_metadata, native_model_matches
from chancery.agents.routes import kimi_home, path_failure

from .. import __version__
from .agy import (
    PERMISSION_MODES, combination_family, combination_settings, is_authentication_required, supports_session_method,
)
from . import grok
from .env import clean_child_env, worker_environment
from .transport import NativeError


RPC = Callable[[str, dict], tuple[dict, dict]]
BindSession = Callable[[str, str, dict], None]


def _kimi_home(_settings: dict, workspace: str, env: dict, saved_kimi_home) -> Path:
    home = Path(saved_kimi_home or kimi_home(workspace, env))
    env["KIMI_CODE_HOME"] = str(home)
    return home


def _dsh_home(settings: dict, _workspace: str, env: dict, _saved_kimi_home) -> Path:
    configured = settings.get("dsh_home") or env.get("DSH_HOME") or "~/.dsh"
    home = Path(configured).expanduser().resolve()
    env["DSH_HOME"] = str(home)
    return home


def _agy_home(_settings: dict, _workspace: str, env: dict, _saved_kimi_home) -> Path:
    return Path(env.get("HOME") or Path.home())


@dataclass(frozen=True)
class _ProviderRules:
    args: tuple[str, ...]
    home: Callable[[dict, str, dict, str | Path | None], Path]
    recovery_method: str
    permission_field: str
    default_permission: str
    form: bool = False
    select_mode: bool = False
    select_default_model: bool = True
    effort_option: str | None = None
    model_name_fallback: bool = False
    prompt_constraints: bool = False
    limitation: str | None = None
    native_modes: dict[str, str | None] | None = None
    native_log: bool = True
    reapply_default_effort: bool = True
    # The native model menu lists wire IDs (DSH ``["account","model"]``, Kimi
    # ``kimi-code/model``); a canonical request is sent as its unique wire ID.
    wire_model_ids: bool = False

    def permission(self, provider: str, settings: dict) -> str:
        return settings.get(f"{provider}_{self.permission_field}") or self.default_permission

    def supports_recovery(self, capabilities: dict) -> bool:
        if self.recovery_method == "session/load":
            return capabilities.get("loadSession") is True
        session_caps = capabilities.get("sessionCapabilities")
        method_name = self.recovery_method.removeprefix("session/")
        return isinstance(session_caps, dict) and isinstance(session_caps.get(method_name), dict)


_ACP_PROVIDERS = {
    "kimi": _ProviderRules(
        args=("acp",),
        home=_kimi_home,
        recovery_method="session/load",
        permission_field="permission_mode",
        default_permission="yolo",
        form=True,
        select_mode=True,
        select_default_model=False,
        effort_option="thinking",
        reapply_default_effort=False,
        wire_model_ids=True,
    ),
    "dsh": _ProviderRules(
        args=("--profile", "acp"),
        home=_dsh_home,
        recovery_method="session/resume",
        permission_field="permission_policy",
        default_permission="auto-approve",
        effort_option="reasoning_effort",
        model_name_fallback=True,
        prompt_constraints=True,
        limitation="DSH does not offer a manual approval queue.",
        wire_model_ids=True,
    ),
    "grok": _ProviderRules(
        args=(),
        home=grok.configure_home,
        recovery_method="session/resume",
        permission_field="permission_mode",
        default_permission="workspace-write",
        effort_option="reasoning_effort",
        model_name_fallback=False,
        native_log=False,
        limitation="In ask mode tools allowed in ~/.claude/settings.json or ~/.grok/config.toml may run without asking.",
    ),
    "agy": _ProviderRules(
        args=("acp", "--stdio"),
        home=_agy_home,
        recovery_method="session/resume",
        permission_field="permission_mode",
        default_permission="native",
        form=True,
        select_mode=True,
        effort_option="thought_level",
        native_modes=PERMISSION_MODES,
        native_log=False,
    ),
}


def _configured_binary(provider: str, settings: dict) -> str:
    if provider != "codex" and provider not in _ACP_PROVIDERS:
        raise ValueError(f"Unknown native provider: {provider}")
    return os.path.expanduser(settings.get(f"{provider}_binary") or provider)


def _binary_path(binary: str) -> str | None:
    resolved = shutil.which(binary)
    return os.path.abspath(resolved) if resolved is not None else None


def provider_status(provider: str, settings: dict, *, timeout: float = 2.0, startup_observation=None) -> dict:
    if provider in EXECUTOR_PROVIDERS and provider not in ADAPTED_EXECUTORS:
        return {"provider": provider, "binary": None, "installed": False, "binary_available": False,
                "available": False, "availability": "unavailable", "version": None, "version_probe_ok": False,
                "transport": "acp_stdio", "limitations": ["adapter_unavailable"], "evidence_scope": "installation_only"}
    binary = _configured_binary(provider, settings)
    limitations = ["Account, model catalog and execution require native session evidence."]
    if provider == "codex" and startup_observation is None:
        from .codex import provider_status as codex_provider_status

        home = settings.get("codex_home")
        return {**codex_provider_status(binary, home, timeout=timeout), "codex_home": home,
                "limitations": limitations}
    if startup_observation is None:
        executable = _binary_path(binary)
    else:
        path = startup_observation["path"]
        executable = path if path_failure(path) is None else None
    version = None
    version_probe_ok = False
    if executable and startup_observation is not None:
        version = startup_observation["version"]
        version_probe_ok = startup_observation["probe"] == "ok"
    elif executable:
        try:
            probe = subprocess.run(
                [executable, "--version"], stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout,
                env=grok.grok_env(home=settings.get("grok_home")) if provider == "grok" else clean_child_env(),
            )
            if probe.returncode == 0:
                lines = (probe.stdout.strip() or probe.stderr.strip()).decode("utf-8", "replace").splitlines()
                version = lines[0] if lines else None
                version_probe_ok = version is not None
        except (OSError, subprocess.TimeoutExpired):
            pass
    if provider == "codex":
        defaults = {"codex_home": settings.get("codex_home")}
    else:
        rules = _ACP_PROVIDERS[provider]
        defaults = {rules.permission_field: rules.permission(provider, settings)}
        if rules.limitation:
            limitations.append(rules.limitation)
        if defaults.get("permission_mode") == "auto":
            limitations.append("Kimi's auto mode disables structured questions.")
    return {
        "provider": provider,
        "binary": executable or binary,
        "installed": executable is not None,
        "binary_available": executable is not None,
        "available": executable is not None,
        "availability": "not_live_verified" if executable else "unavailable",
        "version": version,
        "version_probe_ok": version_probe_ok,
        "transport": "app_server_stdio" if provider == "codex" else "acp_stdio",
        **defaults,
        "limitations": limitations,
        "evidence_scope": "installation_only",
    }


def compose_prompt(provider: str, instruction: str, context: str = "", constraints: str = "") -> str:
    if context:
        instruction += "\n\nContext supplied by the delegating agent:\n" + context
    rules = _ACP_PROVIDERS.get(provider)
    if rules and rules.prompt_constraints and constraints:
        instruction += "\n\nConstraints supplied by the delegating agent:\n" + constraints
    return instruction


def automatic_permission(params: dict, policy: str) -> tuple[dict, dict | None]:
    kind = {"auto-approve": "allow_once", "reject": "reject_once"}.get(policy)
    options = params.get("options")
    if kind and isinstance(options, list):
        candidates = [option.get("optionId") for option in options
                      if isinstance(option, dict) and option.get("kind") == kind]
        if len(candidates) == 1:
            selected = candidates[0]
            if (isinstance(selected, str) and selected
                    and sum(isinstance(option, dict) and option.get("optionId") == selected for option in options) == 1):
                return {"outcome": {"outcome": "selected", "optionId": selected}}, None
    return (
        {"outcome": {"outcome": "cancelled"}},
        {"message": "Native permission has no unique supported one-shot option", "policy": policy},
    )


def _option(result: dict, config_id: str) -> dict | None:
    options = result.get("configOptions")
    if isinstance(options, list):
        matches = [item for item in options if isinstance(item, dict) and item.get("id") == config_id]
        if len(matches) == 1:
            return matches[0]
    return None


def _choices(option: dict):
    options = option.get("options")
    if not isinstance(options, list):
        return
    for choice in options:
        if isinstance(choice, dict):
            if isinstance(choice.get("options"), list):
                yield from _choices(choice)
            elif isinstance(choice.get("value"), str) and choice["value"]:
                yield choice


def _initialization_error(message: str, result: dict, ref: dict) -> NativeError:
    return NativeError(message, origin="native_initialization_response", raw_error=result, native_record_ref=ref)


def grok_menu(result):
    option = _option(result, "model") or {}
    choices = {item["value"]: item.get("name") for item in _choices(option)}
    models = result.get("models")
    available = models.get("availableModels") if isinstance(models, dict) else None
    if isinstance(available, list):
        for item in available:
            if isinstance(item, dict) and isinstance(key := item.get("modelId"), str) and key:
                if not choices.get(key):
                    name = item.get("name")
                    choices[key] = name if isinstance(name, str) and name else None
    effort = _option(result, "reasoning_effort") or {}
    return (option.get("currentValue"), tuple(choices.items()), tuple(item["value"] for item in _choices(effort)),
            effort.get("currentValue"))


class Adapter:
    def __init__(self, provider: str, settings: dict, workspace: str, *, saved_kimi_home=None):
        rules = _ACP_PROVIDERS.get(provider)
        if rules is None:
            raise ValueError(f"Unknown ACP provider: {provider}")
        self.rules = rules
        self.provider = provider
        self.workspace = workspace
        self.env = worker_environment(settings.get("worker_task_id"), settings.get("worker_delegation", {}))
        binary = _configured_binary(provider, settings)
        resolved_binary = _binary_path(binary)
        if resolved_binary is None and os.sep in binary:
            resolved_binary = os.path.abspath(binary)
        executable = resolved_binary or binary
        self.model = settings.get("model")
        self.previous_model = settings.get("effective_model")
        self.reasoning_effort = settings.get("reasoning_effort")
        self.previous_effort = settings.get("effective_reasoning_effort")
        self.agy_mode_lookup = settings.get("agy_working_mode_lookup")
        self.permission_field = rules.permission_field
        self.permission = rules.permission(provider, settings)
        self.session_start_method: str | None = None
        self.session_id: str | None = None
        self.last_configuration = None
        self.options_update = None
        self.mode_update = None
        self.argv = [executable, *rules.args]
        home = rules.home(settings, workspace, self.env, saved_kimi_home)
        self.home_ref = str(home.resolve())
        self.log_root_ref = str(home.resolve() / "sessions") if rules.native_log else ""
        if rules.native_modes is not None and self.permission not in rules.native_modes:
            raise NativeError("Unknown native permission mode", origin="local_capability_rejection",
                              write_status="not_written")
        if provider == "grok":
            self.argv.extend(grok.grok_args(self.permission, settings.get("worker_delegation", {})))
        if provider == "agy" and self.permission == "skip":
            self.argv.append("--dangerously-skip-permissions")

    def open(self, rpc: RPC, session_id: str | None, bind: BindSession, *, configure: bool = True) -> dict:
        caps = {"elicitation": {"form": {}}} if self.rules.form else {}
        initialize, initialize_ref = rpc("initialize", {
            "protocolVersion": 1,
            "clientInfo": {"name": "agent-chancery", "version": __version__},
            "clientCapabilities": caps,
        })
        if type(initialize.get("protocolVersion")) is not int or initialize["protocolVersion"] != 1:
            raise _initialization_error("Native agent did not negotiate ACP protocol version 1", initialize, initialize_ref)
        capabilities = initialize.get("agentCapabilities")
        capabilities = capabilities if isinstance(capabilities, dict) else {}
        method = "session/new"
        params = {"cwd": self.workspace, "mcpServers": []}
        if session_id is not None:
            method = self.rules.recovery_method
            if self.provider == "agy":
                if not supports_session_method(capabilities, "resume"):
                    method = "session/load" if supports_session_method(capabilities, "load") else None
            elif not self.rules.supports_recovery(capabilities):
                method = None
            if method is None:
                raise NativeError(
                    f"Native agent did not advertise {self.rules.recovery_method}", origin="local_capability_rejection",
                    native_record_ref=initialize_ref, write_status="not_written",
                )
            params["sessionId"] = session_id
        self.session_start_method = method
        try:
            try:
                result, ref = rpc(method, params)
            except NativeError as exc:
                if (self.provider != "agy" or method != "session/resume"
                        or not supports_session_method(capabilities, "load")
                        or not isinstance(exc.raw_error, dict)
                        or type(exc.raw_error.get("code")) is not int or exc.raw_error["code"] != -32601):
                    raise
                method = self.session_start_method = "session/load"
                result, ref = rpc(method, params)
        except NativeError as exc:
            if self.provider != "agy" or not isinstance(exc.raw_error, dict) or not is_authentication_required(exc.raw_error):
                raise
            raise NativeError(
                "Native agy session requires authentication", origin="auth_required",
                raw_error={"code": -32000, "message": "Authentication required"},
                native_record_ref=exc.native_record_ref, write_status=exc.write_status,
            ) from exc
        native_id = result.get("sessionId", session_id)
        if not isinstance(native_id, str) or not native_id or (session_id is not None and native_id != session_id):
            raise _initialization_error(f"Missing or mismatched native session ID from {method}", result, ref)
        self.session_id = native_id
        bind(native_id, self.log_root_ref, {
            "initialization_ref": initialize_ref,
            "session_start_basis": ref,
            "session_start_method": method,
        })
        self.agent_info = initialize.get("agentInfo")
        self.capabilities = capabilities
        self.native_config = result
        self.native_config_ref = ref
        self.native_models = result.get("models") if isinstance(result.get("models"), dict) else {}
        self.initial_options = result
        if not configure:
            return {}
        requested_model = self.model if self.model is not None or session_id is None else self.previous_model
        effort = self.reasoning_effort
        if (self.provider == "agy" and session_id is not None and effort is None
                and (self.model is None or self.canonical_model_id(self.model) == self.model)):
            effort = self.previous_effort
        configuration = self.configure(rpc, requested_model, effort,
                                       legacy_load=session_id is not None and method == "session/load")
        return {**configuration, "requested_model": self.model}

    def configure(self, rpc: RPC, model: str | None, effort: str | None, *, legacy_load: bool = False,
                  resolved: bool = False) -> dict:
        result, ref = self._latest_options()
        requested_model, requested_effort = model, effort
        restoring_agy = self.provider == "agy" and self.session_start_method in {"session/resume", "session/load"}
        mode = self.permission
        if self.rules.native_modes is not None:
            mode = self.rules.native_modes[self.permission]
        if restoring_agy and self.permission == "skip":
            mode = self.agy_mode_lookup(
                session_id=self.session_id, home=self.home_ref, workspace=self.workspace,
            ) if self.agy_mode_lookup is not None else None
            if mode is None:
                raise NativeError("The original agy ACP working mode is unverified",
                                  origin="local_configuration_unavailable", write_status="not_written")
        if self.rules.select_mode and self.rules.native_modes is None:
            result, ref, _ = self._select(
                rpc, result, ref, "mode", mode,
                allow_missing_catalog=legacy_load and "configOptions" not in result,
            )
        effort_name = None
        if self.provider == "agy" and model is not None and not resolved:
            model_option = _option(result, "model") or {}
            families = list(_choices(model_option))
            if not any(choice["value"] == model for choice in families):
                efforts = tuple(_choices(_option(result, "thought_level") or {}))
                pair = combination_settings(self.native_models, families, efforts, model_option.get("currentValue"), model)
                if pair is not None:
                    model, advertised_effort = pair
                    if effort is not None and effort != advertised_effort:
                        raise self._selection_error("agy combination and reasoning effort do not agree", result, ref,
                                                    "thought_level", efforts)
                    effort = advertised_effort
                else:
                    combination = combination_family(self.native_models, families, model)
                    if combination is None:
                        raise _initialization_error("Requested agy model is not a unique native combination", result, ref)
                    model, effort_name = combination
        if restoring_agy and (model is None or effort is None and effort_name is None):
            raise NativeError("Prior agy model or reasoning effort was not confirmed",
                              origin="local_configuration_unavailable", write_status="not_written")
        if self.rules.select_default_model or model is not None:
            result, ref, model = self._select(rpc, result, ref, "model", model,
                                              model_name_fallback=self.rules.model_name_fallback and not resolved)
        else:
            model = self._confirmed_value(result, ref, "model")
        effort_option = self.rules.effort_option
        reasoning = None
        option = _option(result, effort_option) if effort_option is not None else None
        if effort_name is not None:
            choices = [choice["value"] for choice in _choices(option or {}) if choice.get("name") == effort_name]
            if len(choices) != 1 or effort is not None and effort != choices[0]:
                raise self._selection_error("agy combination and reasoning effort do not agree", result, ref,
                                            effort_option, _choices(option or {}))
            effort = choices[0]
        if effort_option and (effort is not None or self.rules.reapply_default_effort and option is not None
                              or self.provider == "agy"):
            result, ref, reasoning = self._select(rpc, result, ref, effort_option, effort)
            if self._confirmed_value(result, ref, "model") != model:
                raise self._selection_error("Native model changed after reasoning effort selection", result, ref,
                                            effort_option, _choices(option or {}))
        elif option is not None:
            reasoning = self._confirmed_value(result, ref, effort_option)
        if self.rules.native_modes is not None and mode is not None:
            if restoring_agy:
                result, ref = self._restore_agy_mode(rpc, result, ref, mode)
            else:
                result, ref, _ = self._select(rpc, result, ref, "mode", mode)
            if (self._confirmed_value(result, ref, "model") != model
                    or self._confirmed_value(result, ref, effort_option) != reasoning):
                raise self._selection_error("Native model configuration changed after mode selection", result, ref,
                                            effort_option, _choices(option or {}))
        if self.rules.select_mode:
            observed_mode = self._confirmed_value(result, ref, "mode")
            if mode is not None and observed_mode != mode:
                raise _initialization_error("Native mode changed after model selection", result, ref)
            effective = {"mode": observed_mode, "requested_permission_mode": self.permission}
        else:
            effective = {self.permission_field: self.permission}
        if effort_option:
            effective.update(
                requested_reasoning_effort=requested_effort,
                effective_reasoning_effort=reasoning,
                model_execution="not_verified_by_configuration",
            )
        self.last_configuration = {
            "session_id": self.session_id,
            "session_start_method": self.session_start_method,
            "config_options": result["configOptions"],
            "agent_info": self.agent_info,
            "capabilities": self.capabilities,
            "requested_model": requested_model,
            "effective_model": model,
            **({"native_model_catalog": self.native_models} if self.provider == "agy" else {}),
            **effective,
        }
        return self.last_configuration

    def _restore_agy_mode(self, rpc, result, ref, mode):
        choices = tuple(_choices(_option(result, "mode") or {}))
        if sum(choice["value"] == mode for choice in choices) != 1:
            raise self._selection_error("Requested mode is not a unique native option", result, ref, "mode", choices)
        before = self.mode_update
        configured, mode_ref = rpc("session/set_mode", {"sessionId": self.session_id, "modeId": mode})
        if "configOptions" in configured:
            self.native_config, self.native_config_ref = configured, mode_ref
            return configured, mode_ref
        if self.mode_update is not None and self.mode_update is not before:
            observed, source = self.mode_update
            if observed != mode:
                raise _initialization_error("Native agent did not confirm mode", result, source)
        # An empty acknowledgement or a mode-only notice cannot confirm
        # model and effort after setting mode. Reapplying the same mode via
        # the config option returns the complete readback.
        confirmed, source, _ = self._select(rpc, result, ref, "mode", mode)
        return confirmed, source

    def observe_configuration(self, message: dict, ref: dict) -> None:
        """Remember durable setting notices for this connection's bound session."""
        if message.get("method") != "session/update" or "id" in message or self.session_id is None:
            return
        params = message.get("params")
        if not isinstance(params, dict) or params.get("sessionId") != self.session_id:
            return
        update = params.get("update")
        if not isinstance(update, dict):
            return
        kind = update.get("sessionUpdate")
        if kind == "config_option_update":
            self.options_update = ({"configOptions": update.get("configOptions")}, ref)
        elif kind == "current_mode_update":
            self.mode_update = (update.get("currentModeId"), ref)

    def _latest_options(self):
        if self.options_update is not None and self.options_update[1]["seq"] > self.native_config_ref["seq"]:
            return self.options_update
        return self.native_config, self.native_config_ref

    def verify_configuration(self) -> None:
        configuration = self.last_configuration
        if configuration is None:
            raise NativeError("The original session configuration was not verified",
                              origin="local_configuration_unavailable", write_status="not_written")
        options, ref = self._latest_options()
        for field, option_id in (("effective_model", "model"),
                                 ("effective_reasoning_effort", self.rules.effort_option), ("mode", "mode")):
            expected = configuration.get(field)
            if expected is None:
                continue
            option = _option(options, option_id)
            observed = option.get("currentValue") if option is not None else None
            source = ref
            if (option_id == "mode" and self.mode_update is not None
                    and self.mode_update[1]["seq"] > ref["seq"]):
                observed, source = self.mode_update
            if observed != expected:
                raise NativeError(f"Native session setting changed before prompt: {option_id}",
                                  origin="local_configuration_drift", native_record_ref=source,
                                  write_status="not_written")

    @property
    def accepts_unlisted_models(self):
        return self.provider == "grok" and grok.accepts_unlisted(self.native_models)

    def session_model_menu(self):
        """The current model's effort menu and the native IDs of the other models."""
        if self.provider == "grok":
            return grok_menu({**self.native_config, "models": self.native_models})[:3]
        model = _option(self.native_config, "model") or {}
        current = model.get("currentValue")
        names = tuple((item["value"], item.get("name")) for item in _choices(model))
        efforts = tuple(dict.fromkeys(item["value"] for item in
                                     _choices(_option(self.native_config, self.rules.effort_option) or {})))
        return current, names, efforts

    def canonical_model_id(self, model):
        _, choices, _ = self.session_model_menu()
        if any(value == model for value, _ in choices):
            return model
        if self.provider == "grok":
            return None
        matches = {value for value, name in choices if model == name}
        return next(iter(matches)) if len(matches) == 1 else None

    def agy_catalog(self):
        """Read the native effort menu and attach only independently matched aliases."""
        def current(config, option_id):
            return (_option(config, option_id) or {}).get("currentValue")

        default = (current(self.initial_options, "model"), current(self.initial_options, "thought_level"))
        options, _ = self._latest_options()
        current_model = current(options, "model")
        families = list(_choices(_option(options, "model") or {}))
        efforts = list(_choices(_option(options, "thought_level") or {}))
        listed = self.native_models.get("availableModels")
        if not any(choice["value"] == current_model for choice in families):
            return default, current_model, (), False
        aliases = {}
        for entry in listed if isinstance(listed, list) else ():
            if not isinstance(entry, dict) or not isinstance(identifier := entry.get("modelId"), str):
                continue
            selection = combination_settings(self.native_models, families, efforts, current_model, identifier)
            if selection is not None and selection[0] == current_model:
                aliases.setdefault(selection[1], set()).add(identifier)
        exact = {value: next(iter(ids)) for value, ids in aliases.items() if len(ids) == 1}
        offered = tuple(dict.fromkeys(choice["value"] for choice in efforts))
        return default, current_model, tuple((current_model, value, exact.get(value)) for value in offered), bool(offered)

    @staticmethod
    def _confirmed_value(result: dict, ref: dict, config_id: str) -> str:
        option = _option(result, config_id)
        value = option.get("currentValue") if option is not None else None
        if not isinstance(value, str) or not value:
            raise _initialization_error(f"Missing confirmed native configuration: {config_id}", result, ref)
        return value

    def _record_available_efforts(self, error, config_id, choices):
        if config_id == self.rules.effort_option and (values := list(dict.fromkeys(choice["value"] for choice in choices))):
            error.available_efforts = values
        elif config_id in {"model", self.rules.effort_option}:
            error.available_efforts_reason = "native_effort_menu_not_observed_for_model"
        return error

    def _selection_error(self, message, result, ref, config_id, choices=()):
        return self._record_available_efforts(_initialization_error(message, result, ref), config_id, choices)

    def _select(
        self, rpc: RPC, result: dict, ref: dict, config_id: str, requested: str | None, *,
        model_name_fallback: bool = False, allow_missing_catalog: bool = False,
    ) -> tuple[dict, dict, str]:
        option = _option(result, config_id)
        choices = tuple(_choices(option or {}))
        if self.provider == "grok" and config_id == "model":
            # Some servers list modelId only in models.availableModels.
            menu = dict(self.session_model_menu()[1])
            keys = {choice["value"] for choice in choices}
            choices = tuple({"value": choice["value"], "name": choice.get("name") or menu.get(choice["value"])}
                            for choice in choices)
            choices += tuple({"value": key, "name": name} for key, name in menu.items() if key not in keys)
        if allow_missing_catalog and option is None:
            selected = requested
        else:
            if option is None:
                raise self._selection_error(f"Missing unique native configuration: {config_id}", result, ref, config_id)
            value = option.get("currentValue") if requested is None else requested
            model_lookup = (config_id == "model" and self.rules.wire_model_ids and isinstance(value, str))
            if model_lookup:
                wanted = native_model_matches(self.provider, value, [choice["value"] for choice in choices])
                matches = [choice for choice in choices if choice["value"] in wanted]
                if (not matches and not is_wire_model_id(self.provider, value)
                        and model_name_fallback and model_metadata(value, self.provider) is None):
                    # A legacy display name may resolve, but never to a
                    # different canonical model or across a wire ID.
                    matches = [choice for choice in choices if choice.get("name") == value]
            else:
                matches = [choice for choice in choices if choice["value"] == value]
                if not matches and model_name_fallback:
                    matches = [choice for choice in choices if choice.get("name") == value]
            # Policy admission precedes setup. The live session must opt in
            # independently, and the exact readback below remains mandatory.
            if len(matches) == 1:
                selected = matches[0]["value"]
            elif (not matches and config_id == "model" and isinstance(requested, str) and requested
                  and self.accepts_unlisted_models
                  and not any(choice.get("name") == requested for choice in choices)):
                selected = requested
            else:
                available = ", ".join(choice["value"] for choice in choices)
                message = f"Requested {config_id} is not a unique native option"
                if available:
                    message += f". Available values: {available}"
                raise self._selection_error(message, result, ref, config_id, choices)
        try:
            configured, configured_ref = rpc("session/set_config_option", {
                "sessionId": self.session_id, "configId": config_id, "value": selected,
            })
        except NativeError as error:
            if error.origin == "native_initialization_response":
                self._record_available_efforts(error, config_id, choices)
            raise
        # Even a failed readback can show that the native state changed.
        self.native_config = configured
        self.native_config_ref = configured_ref
        current = (_option(configured, config_id) or {}).get("currentValue")
        if not isinstance(current, str) or not current or current != selected:
            raise self._selection_error(f"Native agent did not confirm {config_id}", configured, configured_ref,
                                        config_id, choices)
        return configured, configured_ref, selected
