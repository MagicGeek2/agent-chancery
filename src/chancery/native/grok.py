"""Grok Build executor. Keep the native home and isolate foreign integrations."""

from pathlib import Path
import re
import subprocess

from .env import clean_child_env
from .transport import NativeError


GROK_ISOLATION_ENV = {
    **{f"GROK_{host}_{feature}_ENABLED": "0" for host in ("CLAUDE", "CURSOR")
       for feature in ("AGENTS", "HOOKS", "MCPS", "RULES", "SKILLS")},
    "GROK_WORKFLOWS": "0",
    "GROK_DISABLE_AUTOUPDATER": "1",
}
_MODES = {
    "read-only": ("--sandbox", "read-only", "--deny", "Edit", "--deny", "Write", "--deny", "Bash"),
    "workspace-write": ("--sandbox", "workspace", "--always-approve"),
    "full-access": ("--sandbox", "off", "--always-approve"),
    "ask": ("--sandbox", "workspace", "--permission-mode", "default"),
}


def configure_home(settings, _workspace, env, _saved_home):
    home = settings.get("grok_home") or env.get("GROK_HOME") or Path(env.get("HOME") or Path.home()) / ".grok"
    home = Path(home).expanduser().resolve()
    env.pop("GROK_CONFIG_PATH", None)
    env.update(GROK_ISOLATION_ENV, GROK_HOME=str(home))
    return home


def grok_env(env=None, *, home=None):
    child = clean_child_env(env)
    configure_home({"grok_home": home}, None, child, None)
    return child


def grok_args(mode, delegation):
    if mode not in _MODES:
        raise NativeError("Unknown Grok permission mode", origin="local_capability_rejection",
                          write_status="not_written")
    args = ["--no-memory"]
    if delegation.get("grant", delegation).get("native_subagent") != "allow":
        args.append("--no-subagents")
    if delegation.get("nested_delegation") != "allow":
        args.extend(("--deny", "MCPTool(agent_chancery__*)"))
    return [*args, *_MODES[mode], "agent", "--no-leader", "stdio"]


def accepts_unlisted(models):
    meta = models.get("_meta") if isinstance(models, dict) else None
    return isinstance(meta, dict) and meta.get("acceptsUnlistedModelIds") is True


def close_confirmed(result):
    meta = result.get("_meta")
    return isinstance(meta, dict) and meta.get("x.ai/closeOutcome") == "closed"


def delete_session(binary, session_id, *, origin, env, timeout=5):
    """Only remove a Chancery-created session in the original home."""
    if (origin != "chancery_created" or not isinstance(session_id, str)
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", session_id)):
        return False
    try:
        result = subprocess.run(
            [binary, "sessions", "delete", session_id], env=grok_env(env), timeout=timeout,
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    message = (result.stdout or b"").lower()
    return (result.returncode == 0 or b"no such session" in message or b"already deleted" in message
            or re.search(rb"session(?: [a-z0-9_-]+)? (?:not found|does not exist)", message) is not None)
