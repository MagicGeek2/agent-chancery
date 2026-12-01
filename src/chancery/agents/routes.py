"""Identify the program and native home a service uses for each family."""

from dataclasses import dataclass
import os
from pathlib import Path
import shutil
import stat

from chancery.common import fingerprint


FAMILIES = ("codex", "claude", "kimi", "dsh")
DISPLAY_NAMES = {"codex": "Codex", "claude": "Claude Code", "kimi": "Kimi Code", "dsh": "DeepSeek Harness",
                 "agy": "Antigravity"}
CODEX_APP_SERVER_SOURCE = "exec"


@dataclass(frozen=True)
class Route:
    family: str
    home: str
    profile: str
    path: str | None
    source: str

    @property
    def entry_id(self):
        return fingerprint([self.family, self.home, self.profile])


def native_route(family, binary, home):
    if os.path.isabs(binary) and os.path.isabs(home):
        return Route(family, str(Path(home).resolve()), "acp" if family in {"dsh", "agy"} else "", binary, "native_launch")
    return None


def route_reference(family, binary, home):
    """Bind an actual native launch, when its executable and home are known."""
    if route := native_route(family, binary, home):
        return {"entry_id": route.entry_id, "path": route.path}
    return None


def kimi_home(cwd, env):
    default = Path(env.get("HOME") or Path.home()) / ".kimi-code"
    return str((Path(cwd) / Path(env.get("KIMI_CODE_HOME") or default).expanduser()).resolve())


def kimi_home_diagnostic(cwd=None, env=None):
    env = os.environ if env is None else env
    cwd = Path.cwd() if cwd is None else cwd
    legacy = env.get("KIMI_HOME")
    if legacy and not env.get("KIMI_CODE_HOME"):
        if str((Path(cwd) / Path(legacy).expanduser()).resolve()) != kimi_home(cwd, env):
            return "KIMI_HOME does not select Kimi Code's home. Use KIMI_CODE_HOME to select a different home."
    return None


def resolve_program(binary, *, env=None, cwd=None):
    env = os.environ if env is None else env
    if os.sep in binary:
        base = Path.cwd() if cwd is None else Path(cwd)
        return os.path.abspath(base / binary)
    found = shutil.which(binary, path=env.get("PATH"))
    return os.path.abspath(found) if found else None


def resolve_codex_app_server(*, env=None, cwd=None):
    env = os.environ if env is None else env
    cwd = Path.cwd() if cwd is None else Path(cwd)
    search = env.get("PATH", os.defpath)
    if search:
        search = os.pathsep.join(os.path.abspath(cwd / item) for item in search.split(os.pathsep))
    if path := shutil.which("codex-app-server", path=search):
        return path
    # Project setup and GUI hosts may supply a restricted PATH.
    user_bin = cwd / Path(env.get("HOME") or Path.home()) / ".local" / "bin" / "codex-app-server"
    return str(user_bin.absolute()) if path_failure(user_bin) is None else None


def resolve_routes(settings, *, source="service_config", env=None, cwd=None, include_agy=False):
    env = os.environ if env is None else env
    cwd = Path.cwd() if cwd is None else cwd
    user_home = Path(env.get("HOME") or Path.home())
    homes = {
        "codex": settings.get("codex_home") or env.get("CODEX_HOME") or user_home / ".codex",
        "claude": env.get("CLAUDE_CONFIG_DIR") or user_home / ".claude",
        "kimi": kimi_home(cwd, env),
        "dsh": settings.get("dsh_home") or env.get("DSH_HOME") or user_home / ".dsh",
        "agy": user_home,
    }
    routes = {}
    for family in (*FAMILIES, "agy") if include_agy else FAMILIES:
        binary = os.path.expanduser(settings.get(f"{family}_binary") or family)
        path = resolve_program(binary, env=env, cwd=cwd)
        home = str((Path(cwd) / Path(homes[family]).expanduser()).resolve())
        routes[family] = Route(family, home, "acp" if family in {"dsh", "agy"} else "", path, source)
    return routes


def path_failure(path):
    if path is None:
        return "missing"
    try:
        info = os.stat(path)
    except (FileNotFoundError, NotADirectoryError):
        return "missing"
    except OSError:
        return "not_executable"
    if not stat.S_ISREG(info.st_mode) or not os.access(path, os.X_OK):
        return "not_executable"
    return None


def program_file_identity(path):
    try:
        info = os.stat(path)
    except OSError:
        return None
    return fingerprint([info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns])
