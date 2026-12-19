"""Identify the program and native home a service uses for each family."""

from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import shlex
import shutil
import stat

from chancery.common import fingerprint
from chancery.providers import BASE_ROUTE_FAMILIES, PROVIDER_DISPLAY_NAMES


FAMILIES = BASE_ROUTE_FAMILIES
DISPLAY_NAMES = PROVIDER_DISPLAY_NAMES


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
        return Route(family, str(Path(home).resolve()), "acp" if family in {"dsh", "agy", "grok"} else "", binary, "native_launch")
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
    search = env.get("PATH", os.defpath)
    if cwd is not None and search:
        search = os.pathsep.join(os.path.abspath(Path(cwd) / item) for item in search.split(os.pathsep))
    found = shutil.which(binary, path=search)
    return os.path.abspath(found) if found else None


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
        "grok": settings.get("grok_home") or env.get("GROK_HOME") or user_home / ".grok",
    }
    routes = {}
    for family in (*FAMILIES, "agy") if include_agy else FAMILIES:
        binary = os.path.expanduser(settings.get(f"{family}_binary") or family)
        path = resolve_program(binary, env=env, cwd=cwd)
        home = str((Path(cwd) / Path(homes[family]).expanduser()).resolve())
        routes[family] = Route(family, home, "acp" if family in {"dsh", "agy", "grok"} else "", path, source)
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


def _stamp(info):
    return [info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def _shim_identity(data):
    # Inspect only literal exec paths. Never evaluate shell substitutions.
    targets = []
    for line in data.decode("utf-8", errors="replace").splitlines():
        if not line.lstrip().startswith("exec "):
            continue
        try:
            parts = shlex.split(line)
        except ValueError:
            continue
        if len(parts) >= 2 and os.path.isabs(parts[1]) and "$" not in parts[1]:
            target = os.path.realpath(parts[1])
            try:
                targets.append((target, _stamp(os.stat(target))))
            except OSError:
                targets.append((target, None))
    return sha256(data).hexdigest(), targets


def program_file_identity(path):

    try:
        link = os.lstat(path)
        resolved = os.path.realpath(path)
        info = os.stat(resolved)
        shim = None
        if stat.S_ISREG(info.st_mode) and info.st_size < 8192:
            try:
                with open(resolved, "rb") as source:
                    shim = _shim_identity(source.read(8192))
            except OSError:
                pass  # Execute-only wrappers still have a usable filesystem identity.
    except OSError:
        return None
    return fingerprint([_stamp(link), resolved, _stamp(info), shim])
