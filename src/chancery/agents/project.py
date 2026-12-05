"""Read and update the Chancery entry in a host's project configuration."""

from collections.abc import Mapping
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import stat
import subprocess
from tempfile import NamedTemporaryFile
from uuid import uuid4

from chancery.api.identity import CALLER_FAMILIES
from chancery.common import dumps
from chancery.native.env import clean_child_env
from chancery.state.archive import parse_json

from .routes import FAMILIES, resolve_routes


SERVER_NAME = "agent_chancery"
PROJECT_FILES = {"claude": (".mcp.json", "mcpServers"), "codex": (".codex/config.toml", "mcp_servers")}
PERMISSION_CHOICES = tuple(
    f"{sandbox}/{approval}"
    for sandbox in ("native", "read-only", "workspace-write", "danger-full-access")
    for approval in ("native", "untrusted", "on-request", "never")
)
ROUTE_ARGS = {f"--{family}-binary" for family in (*FAMILIES, "agy")} | {
    "--dsh-home", "--codex-home", "--codex-queue-binary",
}
VALUE_ARGS = ROUTE_ARGS | {
    "--state-dir", "--caller-family", "--route-id", "--kimi-permission-mode", "--dsh-permission-policy", "--codex-allow-permission",
}
BOOLEAN_ARGS = {"--codex-desktop-notify", "--claude-hook-wake"}
PATH_ENV = {"HOME", "PATH", "CODEX_HOME", "CLAUDE_CONFIG_DIR", "KIMI_CODE_HOME", "DSH_HOME"}


class ProjectError(RuntimeError):
    pass


class ProjectPending(ProjectError):
    """The existing project entry needs review before it can be changed."""


def _read_file(path):
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(mode):
        raise ProjectError("The project configuration must be a regular file")
    return path.read_bytes()


def target_path(project, relative):
    path = project / relative
    for parent in path.parents:
        if parent == project:
            break
        if parent.is_symlink():
            raise ProjectError("A project configuration directory is a symbolic link")
    return path


@dataclass
class ProjectFile:
    client: str
    path: Path
    old: bytes | None
    document: Mapping

    @property
    def section(self):
        return PROJECT_FILES[self.client][1]

    @property
    def entry(self):
        return (self.document.get(self.section) or {}).get(SERVER_NAME)


def project_file(project, client):
    relative, section = PROJECT_FILES[client]
    path = target_path(project, relative)
    old = _read_file(path)
    if client == "codex":
        import tomlkit
        from tomlkit.exceptions import TOMLKitError

        try:
            document = tomlkit.parse(old or b"")
        except (TOMLKitError, UnicodeError) as exc:
            raise ProjectError("The Codex project configuration is invalid TOML") from exc
    else:
        try:
            document = parse_json(old) if old is not None else {}
        except (ValueError, UnicodeError) as exc:
            raise ProjectError("The Claude project configuration is invalid JSON") from exc
    if not isinstance(document, Mapping) or not isinstance(document.get(section, {}), Mapping):
        raise ProjectError("The project MCP configuration is not a mapping")
    item = document.get(section, {}).get(SERVER_NAME)
    if item is not None and not isinstance(item, Mapping):
        raise ProjectError("The existing Chancery project entry is not a mapping")
    return ProjectFile(client, path, old, document)


def _safe_path(path):
    return (isinstance(path, str) and path
            and not re.search(r"[\x00-\x1f\x7f]", path)
            and (path.startswith(("/", "~/", "./", "../")) or re.fullmatch(r"[\w./\-]+", path)))


def _serve_options(item):
    args = item.get("args")
    command = item.get("command")
    if not _safe_path(command) or not isinstance(args, list) or not all(isinstance(arg, str) for arg in args):
        raise ProjectError("The existing Chancery command does not have a supported structure")
    if Path(command).name == "chancery" and args[:1] == ["serve"]:
        args = args[1:]
    elif re.fullmatch(r"python(?:3(?:\.\d+)?)?", Path(command).name) and args[:5] == [
        "-I", "-B", "-m", "chancery.cli", "serve",
    ]:
        args = args[5:]
    else:
        raise ProjectError("The existing Chancery entry uses a custom launcher")
    while args:
        token, *args = args
        flag, equals, value = token.partition("=")
        key = flag.removeprefix("--").replace("-", "_")
        if flag in BOOLEAN_ARGS and not equals:
            yield key, True
            continue
        if flag not in VALUE_ARGS or not (equals or args):
            raise ProjectError("A custom argument prevents a safe replacement of the Chancery entry")
        if not equals:
            value, *args = args
        if flag in ROUTE_ARGS | {"--state-dir"}:
            valid = _safe_path(value)
        elif flag == "--route-id":
            valid = bool(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]*", value))
        elif flag == "--codex-allow-permission":
            valid = value in PERMISSION_CHOICES
        else:
            valid = value in {
                "--caller-family": CALLER_FAMILIES,
                "--kimi-permission-mode": ("default", "yolo", "auto"),
                "--dsh-permission-policy": ("auto-approve", "reject"),
            }[flag]
        if not valid:
            raise ProjectError("A custom argument prevents a safe replacement of the Chancery entry")
        yield key, value


def serve_settings(item):
    return dict(_serve_options(item))


def serve_binding(item):
    from chancery.policy.selection import RouteBinding

    options = list(_serve_options(item))
    settings = dict(options)
    settings["codex_allow_permission"] = [value for key, value in options if key == "codex_allow_permission"] or None
    return RouteBinding.from_settings(settings)


def legacy_permission_sets(item):
    """Extract v0.2.5 permission inputs and effective sets for one route."""
    options = list(_serve_options(item))
    settings = dict(options)
    declared = {"codex": tuple(value for key, value in options if key == "codex_allow_permission")}
    for provider, key in (("kimi", "kimi_permission_mode"), ("dsh", "dsh_permission_policy")):
        declared[provider] = (settings[key],) if key in settings else ()
    effective = {
        "codex": tuple(dict.fromkeys(("native/native", *declared["codex"]))),
        "kimi": declared["kimi"] or ("yolo",),
        "dsh": declared["dsh"] or ("auto-approve",),
    }
    return {"declared": declared, "effective": effective}


def project_environment(entry, *, complete=False):
    env = os.environ.copy()
    existing = entry.get("env", {}) if entry else {}
    if not isinstance(existing, Mapping):
        raise ProjectError("The existing project environment is not a mapping")
    for key, value in existing.items():
        if (complete or key in PATH_ENV) and isinstance(value, str):
            env[key] = os.path.expandvars(value)
    return env


def routes_from_project(project, client):
    found = {}
    for name in (client,) if client else PROJECT_FILES:
        entry = project_file(project, name).entry
        if entry is not None:
            env = project_environment(entry)
            cwd = entry.get("cwd", str(project))
            if not _safe_path(cwd):
                raise ProjectError("The project MCP working directory cannot be resolved")
            found[name] = (resolve_routes(serve_settings(entry), env=env, cwd=project / Path(cwd).expanduser()), env)
    if not found:
        raise ProjectError("Run chancery setup for this project before probing its routes")
    if len(found) > 1 and found["claude"][0] != found["codex"][0]:
        raise ProjectError("This project's Claude and Codex routes differ. Choose one with --client.")
    return next(iter(found.values()))


def configuration_bytes(file):
    if file.client == "codex":
        return file.document.as_string().encode("utf-8")
    return (json.dumps(file.document, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")


def atomic_write(path, data, *, expected, mode=0o600):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if _read_file(path) != expected:
        raise ProjectError("The project file changed during configuration. Review it and retry.")
    if expected is not None:
        mode = stat.S_IMODE(path.lstat().st_mode)
    temporary = None
    try:
        with NamedTemporaryFile(dir=path.parent, prefix=".chancery-setup-", delete=False) as stream:
            temporary = Path(stream.name)
            os.fchmod(stream.fileno(), mode)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if _read_file(path) != expected:
            raise ProjectError("The project file changed during configuration. Review it and retry.")
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def write_setup_backup(project, root, data):
    directory = target_path(project, ".agent-chancery-setup-backups")
    if directory.is_relative_to(root) or directory.is_symlink():
        raise ProjectError("The backup location is not safely outside the state root")
    directory.mkdir(mode=0o700, exist_ok=True)
    backup = directory / (uuid4().hex + ".json")
    atomic_write(backup, (dumps(data) + "\n").encode("utf-8"), expected=None)
    return backup


def _claude_add(project, file, entry, binary):
    if binary is None:
        raise ProjectError("Claude Code is unavailable. Install it and rerun setup.")
    argv = [binary, "mcp", "add", "--scope", "project", "--transport", "stdio", SERVER_NAME,
            "-e", f"PATH={entry['env']['PATH']}", "--", entry["command"], *entry["args"]]
    env = clean_child_env()
    if config_home := os.environ.get("CLAUDE_CONFIG_DIR"):
        env["CLAUDE_CONFIG_DIR"] = config_home
    try:
        result = subprocess.run(argv, cwd=project, env=env, stdin=subprocess.DEVNULL,
                                capture_output=True, timeout=15)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ProjectError("Claude's project MCP installation did not complete") from exc
    if result.returncode != 0:
        raise ProjectError("Claude's project MCP installation returned a failure")
    updated = project_file(project, "claude")
    old_entries = file.document.get(file.section, {})
    other_entries = {key: value for key, value in updated.document[updated.section].items() if key != SERVER_NAME}
    if other_entries != old_entries or any(
        updated.document.get(key) != value for key, value in file.document.items() if key != file.section
    ):
        raise ProjectError("Claude did not preserve the expected project configuration")
    actual = updated.entry
    if not actual or any(actual.get(key) != value for key, value in entry.items()):
        raise ProjectError("Claude did not install the expected Chancery entry")


def install_entry(project, root, file, desired, *, claude_binary, replace, manage_path):
    old = file.entry
    if old is not None:
        serve_settings(old)
    if old is not None and (old.get("type", "stdio") != "stdio" or not isinstance(old.get("env", {}), Mapping)):
        raise ProjectError("The existing Chancery entry has an incompatible transport or environment")
    had_env = old is not None and "env" in old
    prior = old or {}
    changes = {key: value for key, value in desired.items() if key != "env" and prior.get(key) != value}
    old_environment = prior.get("env", {})
    old_path = old_environment.get("PATH")
    wanted_path = desired["env"]["PATH"]
    change_path = (old_path is None or manage_path) and old_path != wanted_path
    if file.client == "claude" and old is not None and (changes or change_path) and not replace:
        raise ProjectPending("The Claude project entry differs. Review the proposed settings and rerun with --replace after approval.")
    if not changes and not change_path:
        return None, False
    fields = [{"path": [key], "existed": key in prior, "value": prior.get(key)} for key in changes]
    if change_path:
        fields.append({"path": ["env", "PATH"], "existed": "PATH" in old_environment, "value": old_path})
    if any(key in prior and key not in {"type", "command", "args", "cwd"} for key in changes):
        raise ProjectPending("The existing Chancery fields cannot be backed up safely")
    if ("cwd" in changes and "cwd" in prior and not _safe_path(prior["cwd"])):
        raise ProjectPending("The existing working directory cannot be backed up safely")
    backup = write_setup_backup(project, root, {
        "file": file.path.relative_to(project).as_posix(), "server": SERVER_NAME,
        "entry_existed": file.entry is not None, "env_existed": had_env, "prior_fields": fields,
    })
    if file.client == "claude" and old is None:
        _claude_add(project, file, desired, claude_binary)
    else:
        servers = file.document.setdefault(file.section, {})
        if old is None:
            servers[SERVER_NAME] = {}
        entry = servers[SERVER_NAME]
        for key, value in changes.items():
            entry[key] = value
        if change_path:
            entry.setdefault("env", {})["PATH"] = wanted_path
        atomic_write(file.path, configuration_bytes(file), expected=file.old)
    return backup, change_path
