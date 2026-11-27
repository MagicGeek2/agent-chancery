"""Map the two native startup sequences onto a common session attachment."""

from __future__ import annotations

import os
import shutil
import subprocess
from collections.abc import Callable
from pathlib import Path

from chancery.agents.routes import kimi_home, path_failure

from .. import __version__
from .transport import NativeError


RPC = Callable[[str, dict], tuple[dict, dict]]
BindSession = Callable[[str, str, dict], None]


def _configured_binary(provider: str, settings: dict) -> str:
    if provider not in ("kimi", "dsh", "codex"):
        raise ValueError(f"Unknown native provider: {provider}")
    return os.path.expanduser(settings.get(f"{provider}_binary") or provider)


def _binary_path(binary: str) -> str | None:
    resolved = shutil.which(binary)
    return os.path.abspath(resolved) if resolved is not None else None


def _permission_settings(provider: str, settings: dict) -> tuple[str, str]:
    if provider == "kimi":
        return "permission_mode", settings.get("kimi_permission_mode") or "yolo"
    return "permission_policy", settings.get("dsh_permission_policy") or "auto-approve"


def provider_status(provider: str, settings: dict, *, timeout: float = 2.0, startup_observation=None) -> dict:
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
        defaults = dict([_permission_settings(provider, settings)])
    if provider == "dsh":
        limitations.append("DSH does not offer a manual approval queue.")
    elif defaults.get("permission_mode") == "auto":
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
    if provider == "dsh" and constraints:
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


class Adapter:
    def __init__(self, provider: str, settings: dict, workspace: str, *, saved_kimi_home=None):
        if provider not in ("kimi", "dsh"):
            raise ValueError(f"Unknown ACP provider: {provider}")
        self.provider = provider
        self.workspace = workspace
        self.env = os.environ.copy()
        binary = _configured_binary(provider, settings)
        resolved_binary = _binary_path(binary)
        if resolved_binary is None and os.sep in binary:
            resolved_binary = os.path.abspath(binary)
        executable = resolved_binary or binary
        self.model = settings.get("model")
        self.previous_model = settings.get("effective_model")
        self.reasoning_effort = settings.get("reasoning_effort")
        self.permission_field, self.permission = _permission_settings(provider, settings)
        self.session_start_method: str | None = None
        self.session_id: str | None = None
        if provider == "kimi":
            self.argv = [executable, "acp"]
            home = Path(saved_kimi_home or kimi_home(workspace, self.env))
            self.env["KIMI_CODE_HOME"] = str(home)
        else:
            self.argv = [executable, "--profile", "acp"]
            configured = settings.get("dsh_home") or self.env.get("DSH_HOME") or "~/.dsh"
            home = Path(configured).expanduser().resolve()
            self.env["DSH_HOME"] = str(home)
        self.home_ref = str(home.resolve())

    def open(self, rpc: RPC, session_id: str | None, bind: BindSession) -> dict:
        is_kimi = self.provider == "kimi"
        requested_model = self.model if self.model is not None or session_id is None else self.previous_model
        caps = {"elicitation": {"form": {}}} if is_kimi else {}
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
            method = "session/load" if is_kimi else "session/resume"
            session_caps = capabilities.get("sessionCapabilities")
            if is_kimi:
                supported = capabilities.get("loadSession") is True
            else:
                supported = isinstance(session_caps, dict) and isinstance(session_caps.get("resume"), dict)
            if not supported:
                raise NativeError(
                    f"Native agent did not advertise {method}", origin="local_capability_rejection",
                    native_record_ref=initialize_ref, write_status="not_written",
                )
            params["sessionId"] = session_id
        self.session_start_method = method
        result, ref = rpc(method, params)
        native_id = result.get("sessionId", session_id)
        if not isinstance(native_id, str) or not native_id or (session_id is not None and native_id != session_id):
            raise _initialization_error(f"Missing or mismatched native session ID from {method}", result, ref)
        self.session_id = native_id
        bind(native_id, str(Path(self.home_ref) / "sessions"), {
            "initialization_ref": initialize_ref,
            "session_start_basis": ref,
            "session_start_method": method,
        })

        if is_kimi:
            result, ref, _ = self._select(
                rpc, result, ref, "mode", self.permission,
                allow_missing_catalog=session_id is not None and "configOptions" not in result,
            )
            if requested_model is not None:
                result, ref, _ = self._select(rpc, result, ref, "model", requested_model)
            model = self._confirmed_value(result, ref, "model")
            if self._confirmed_value(result, ref, "mode") != self.permission:
                raise _initialization_error("Native mode changed after model selection", result, ref)
            effective = {"mode": self.permission, "requested_permission_mode": self.permission}
        else:
            result, ref, model = self._select(rpc, result, ref, "model", requested_model, model_name_fallback=True)
            reasoning = None
            if self.reasoning_effort is not None or _option(result, "reasoning_effort") is not None:
                result, ref, reasoning = self._select(rpc, result, ref, "reasoning_effort", self.reasoning_effort)
            if self._confirmed_value(result, ref, "model") != model:
                raise _initialization_error("Native model changed after reasoning effort selection", result, ref)
            effective = {
                "permission_policy": self.permission,
                "requested_reasoning_effort": self.reasoning_effort,
                "effective_reasoning_effort": reasoning,
                "model_execution": "not_verified_by_configuration",
            }
        return {
            "session_id": native_id,
            "session_start_method": method,
            "config_options": result["configOptions"],
            "agent_info": initialize.get("agentInfo"),
            "capabilities": capabilities,
            "requested_model": self.model,
            "effective_model": model,
            **effective,
        }

    @staticmethod
    def _confirmed_value(result: dict, ref: dict, config_id: str) -> str:
        option = _option(result, config_id)
        value = option.get("currentValue") if option is not None else None
        if not isinstance(value, str) or not value:
            raise _initialization_error(f"Missing confirmed native configuration: {config_id}", result, ref)
        return value

    def _select(
        self, rpc: RPC, result: dict, ref: dict, config_id: str, requested: str | None, *,
        model_name_fallback: bool = False, allow_missing_catalog: bool = False,
    ) -> tuple[dict, dict, str]:
        option = _option(result, config_id)
        if allow_missing_catalog and option is None:
            selected = requested
        else:
            if option is None:
                raise _initialization_error(f"Missing unique native configuration: {config_id}", result, ref)
            value = option.get("currentValue") if requested is None else requested
            choices = list(_choices(option))
            matches = [choice for choice in choices if choice["value"] == value]
            if not matches and model_name_fallback:
                matches = [choice for choice in choices if choice.get("name") == value]
            if len(matches) != 1:
                raise _initialization_error(f"Requested {config_id} is not a unique native option", result, ref)
            selected = matches[0]["value"]
        configured, configured_ref = rpc("session/set_config_option", {
            "sessionId": self.session_id, "configId": config_id, "value": selected,
        })
        if self._confirmed_value(configured, configured_ref, config_id) != selected:
            raise _initialization_error(f"Native agent did not confirm {config_id}", configured, configured_ref)
        return configured, configured_ref, selected
