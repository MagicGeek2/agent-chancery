"""Observe native programs and publish only whitelisted inventory facts."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
import errno
import http.client
import json
import logging
import os
from pathlib import Path
import re
import select
import socket
import sqlite3
import subprocess
from tempfile import NamedTemporaryFile, TemporaryDirectory
from time import monotonic
from threading import Condition, Event, Lock, Thread

from chancery import __version__
from chancery.common import dumps, fingerprint, utc_now
from chancery.native import NativeError, Transport, encode
from chancery.native.adapter import _choices, _option
from chancery.native.agy import combination_settings, is_authentication_required, supports_session_method
from chancery.native.env import clean_child_env
from chancery.native.process import stop_probe_group
from chancery.state import _flock_try, _open_private, write_busy
from chancery.state.v025_extension import CC_SWITCH_VERSIONS_DDL, PROGRAM_LAUNCH_DDL
from chancery.state.write_batches import MAX_ROWS, WriteBudget, encoded_size

from . import mark_alias_stale, observation, put_entry, put_program, version_observed_at
from .cc_switch import VERSION_FIELDS, current_card_ids, read_cards, version_observations
from .routes import CODEX_APP_SERVER_SOURCE, path_failure, program_file_identity, resolve_codex_app_server


PROBE_SECONDS = 20
VERSION_SECONDS = 2
AGY_AUTH_SECONDS = 15
AGY_AUTH_TTL_SECONDS = 30
AGY_MENU_TTL_SECONDS = 30
AGY_MENU_SECONDS = 10
AGY_ADMISSION_MENU_SECONDS = 5
_AGY_CONTEXT_ENV = {
    "HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME",
    "GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_CLOUD_PROJECT", "GOOGLE_CLOUD_LOCATION",
    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
    "SSL_CERT_FILE", "SSL_CERT_DIR", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS",
}
_AGY_AUTH_SOURCE = "agy_acp_session_new"
_APP_SERVER_VERSION_LOCK = Lock()
EXEC_ERRORS = {getattr(errno, name) for name in (
    "EACCES", "EPERM", "ENOENT", "ENOTDIR", "ENOEXEC", "ELOOP", "ETXTBSY",
    "EBADEXEC", "EBADARCH", "ESHLIBVERS", "EBADMACHO",
) if hasattr(errno, name)}
VERSION_LINE = re.compile(
    r"(?:(?:codex(?:-cli|-app-server)?|dsh|DeepSeek Harness|claude|Claude Code|kimi|Kimi(?: Code)?(?: CLI)?|agy)"
    r"(?:,? version)?[ :]+)?\d+\.\d+\.\d+(?:[-+][A-Za-z0-9.-]{1,40})?(?: \((?:Claude Code|Kimi Code)\))?",
    re.IGNORECASE,
)
CLAUDE_AUTH_METHODS = {"oauth_token", "api_key", "oauth", "claude.ai", "anthropic_console", "bedrock", "vertex", "foundry"}
KIMI_MANAGED_STATES = {"authenticated", "expired", "revoked", "unauthenticated", "not_authenticated", "logged_out"}


@dataclass(frozen=True)
class Probe:
    version: str | None
    probe: str
    auth: dict | None
    auth_timed_out: bool = False
    started_on_timeout: bool = False
    executable_identity: str | None = None

    @property
    def timed_out(self):
        return self.probe == "timeout"


def _dict_json(raw):
    try:
        result = json.loads(raw)
    except (ValueError, UnicodeError):
        return {}
    return result if isinstance(result, dict) else {}


def _dict(value):
    return value if isinstance(value, dict) else {}


def _child_env(route, env):
    env = clean_child_env(env)
    if route.family == "agy":
        return env
    home_keys = {"codex": "CODEX_HOME", "claude": "CLAUDE_CONFIG_DIR", "kimi": "KIMI_CODE_HOME", "dsh": "DSH_HOME"}
    return env | {home_keys[route.family]: route.home}


class _ProbeDeadline(subprocess.TimeoutExpired):
    """The budget expired before a process could be started."""


def _bounded_run(argv, env, deadline, limit, *, cwd=None):
    remaining = min(limit, deadline - monotonic())
    if remaining <= 0:
        raise _ProbeDeadline(argv, limit)
    return subprocess.run(argv, env=env, cwd=cwd, stdin=subprocess.DEVNULL, capture_output=True, timeout=remaining)


def _launch_failure(executable, error):
    if error.errno not in EXEC_ERRORS:
        return None
    if error.errno in (errno.ENOENT, errno.ENOTDIR):
        if os.sep not in executable or path_failure(executable) == "missing":
            return "missing"
    return "not_executable"


def check_launch(route, binary, workspace):
    """Ask the OS to start the version child without waiting for its output."""
    executable = route.path or binary
    try:
        # run() launches before checking the timeout and always reaps the child.
        subprocess.run([executable, "--version"], cwd=workspace, env=_child_env(route, os.environ.copy()), timeout=0,
                       stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:
        return True, None
    except OSError as error:
        failure = None if error.filename == workspace else _launch_failure(executable, error)
        return False, failure
    return True, None


def _version(path, env, deadline, limit, *, cwd=None):
    try:
        result = _bounded_run([path, "--version"], env, deadline, limit, cwd=cwd)
    except _ProbeDeadline:
        return None, "timeout", False
    except subprocess.TimeoutExpired:
        return None, "timeout", True
    except OSError as error:
        return None, _launch_failure(path, error) or "version_failed", False
    if result.returncode == 0:
        for line in (result.stdout + b"\n" + result.stderr).decode("utf-8", "replace").splitlines():
            line = line.strip()
            if len(line) <= 100 and VERSION_LINE.fullmatch(line):
                return line, "ok", False
    return None, "version_failed", False


def _program_observation(db, route):
    return db.execute("SELECT * FROM v025_program_observation WHERE entry_id=? AND path=?",
                      (route.entry_id, route.path)).fetchone()


def _same_program_file(record, identity):
    return (identity is not None and record is not None and "file_identity" in record.keys()
            and record["file_identity"] == identity)


def _observe_app_server_version(state, route, env, cwd):
    with _APP_SERVER_VERSION_LOCK:
        path = route.path
        identity = program_file_identity(path)
        with state.read() as db:
            current = _program_observation(db, route)
        if _same_program_file(current, identity):
            return current["version"]
        observed_at = utc_now()
        version, probe, started = _version(path, env, monotonic() + VERSION_SECONDS, VERSION_SECONDS, cwd=cwd)
        if identity is None or program_file_identity(path) != identity:
            return None
        with state.write() as db:
            current = _program_observation(db, route)
            if _same_program_file(current, identity):
                return current["version"]
            put_entry(db, route, observed_at)
            _record_version(db, route, Probe(version, probe, None, started_on_timeout=started),
                            "service_start", observed_at, current, file_identity=identity)
        return version


def record_app_server_launch(db, route, version, identity, observed_at):
    """Publish a version from the executable that completed the native handshake."""
    if identity is None or program_file_identity(route.path) != identity:
        return
    before = _program_observation(db, route)
    if _same_program_file(before, identity) and before["version"] is not None:
        return
    release = f"codex-app-server {version}"
    confirmed = len(release) <= 100 and VERSION_LINE.fullmatch(release)
    put_entry(db, route, observed_at)
    probe = Probe(release if confirmed else None, "ok" if confirmed else "version_failed", None)
    _record_version(db, route, probe, "service_start", observed_at, before, file_identity=identity)


def codex_app_server_status(*, env=None, cwd=None, state=None, route=None):
    env = clean_child_env(env)
    path = resolve_codex_app_server(env=env, cwd=cwd)
    if path is None:
        return {"mode": "cli"}
    if state is None:
        version, _, _ = _version(path, env, monotonic() + VERSION_SECONDS, VERSION_SECONDS, cwd=cwd)
    else:
        version = _observe_app_server_version(state, replace(route, path=path), env, cwd)
    return {"mode": "standalone", "path": path, "version": version, "session_source": CODEX_APP_SERVER_SOURCE}


def codex_auth(result):
    lines = (result.stdout + b"\n" + result.stderr).decode("utf-8", "replace").splitlines()
    for line in map(str.strip, lines):
        if result.returncode == 0:
            if re.fullmatch(r"Logged in using ChatGPT[.!]?", line, re.IGNORECASE):
                return {"status": "logged_in", "method": "chatgpt"}
            if re.fullmatch(r"Logged in using (?:an )?API key(?:[ \t:-].*)?", line, re.IGNORECASE):
                return {"status": "configured", "method": "api_key"}
        if result.returncode == 1 and re.fullmatch(r"Not logged in[.!]?", line, re.IGNORECASE):
            return {"status": "logged_out"}
    return {"status": "unknown"}


def claude_auth(result):
    status = _dict_json(result.stdout)
    if result.returncode == 0 and status.get("loggedIn") is True:
        outcome = {"status": "logged_in"}
        method = status.get("authMethod")
        if isinstance(method, str) and method in CLAUDE_AUTH_METHODS:
            outcome["method"] = method
        return outcome
    if result.returncode in (0, 1) and status.get("loggedIn") is False:
        return {"status": "logged_out"}
    return {"status": "unknown"}


def kimi_auth(data):
    managed = data.get("managed_provider")
    native = managed.get("status") if isinstance(managed, dict) else None
    if native == "authenticated":
        return {"status": "logged_in", "method": "managed_oauth", "native_status": native}
    if isinstance(native, str) and native in KIMI_MANAGED_STATES:
        return {"status": "unknown", "native_status": native}
    return {"status": "unknown"}


def _kimi_ready(stream, port, deadline):
    pending = b""
    while len(pending) < 65536:
        remaining = deadline - monotonic()
        if remaining <= 0 or not select.select([stream], [], [], remaining)[0]:
            raise TimeoutError
        data = os.read(stream.fileno(), 4096)
        if not data:
            return None
        pending += data
        while b"\n" in pending:
            line, pending = pending.split(b"\n", 1)
            message = _dict_json(line)
            token = message.get("token")
            if (message.get("origin") == f"http://127.0.0.1:{port}"
                    and isinstance(token, str) and 0 < len(token) <= 1024 and token.isascii()
                    and token.isprintable()):
                return token
    return None


def _kimi_web(route, env, deadline):
    with socket.socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
    argv = [route.path, "web", "--host", "127.0.0.1", "--port", str(port), "--json"]
    with subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, env=env) as process:
        try:
            token = _kimi_ready(process.stdout, port, deadline)
            if not token:
                return {"status": "unknown"}
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=remaining)
            try:
                connection.request("GET", "/api/v1/auth", headers={"Authorization": f"Bearer {token}"})
                reply = connection.getresponse()
                body = _dict_json(reply.read(65536)) if reply.status == 200 else {}
            finally:
                connection.close()
            data = body.get("data")
            if body.get("code") == 0 and isinstance(data, dict):
                return kimi_auth(data)
            return {"status": "unknown"}
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    process.kill()


def probe_agy_models(binary, *, env=None, cwd=None, timeout=AGY_MENU_SECONDS):
    """Observe agy's public CLI menu. The labels alone do not select ACP options."""
    observation = {"source": "agy_models_cli", "observed_at": utc_now(), "items": [],
                   "limitations": ["execution_availability_unverified"]}
    try:
        with subprocess.Popen(
            [binary, "models"], env=clean_child_env(env), cwd=cwd, start_new_session=True,
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        ) as child:
            try:
                stdout, _ = child.communicate(timeout=timeout)
            except subprocess.TimeoutExpired:
                stop_probe_group(child)
                return {**observation, "status": "timeout"}
        if child.returncode:
            return {**observation, "status": "error"}
    except (OSError, ValueError):
        return {**observation, "status": "error"}
    entries = {}
    for row in stdout.decode("utf-8", "replace").splitlines():
        identifier, _, label = map(str.strip, row.partition("\t"))
        if not identifier or not label:
            continue
        item = entries.setdefault(identifier, {"combination_id": identifier, "display_name": label})
        if item["display_name"] != label:
            item["conflicting_names"] = True
    if any(item.get("conflicting_names") for item in entries.values()):
        observation["limitations"].append("conflicting_combination_names")
    return {**observation, "status": "observed" if entries else "empty", "items": list(entries.values())}


def _agy_menu(result):
    models = _dict(result.get("models"))
    available = models.get("availableModels")
    menu = {"models": {"availableModels": []}, "configOptions": []}
    if isinstance(current := models.get("currentModelId"), str) and current:
        menu["models"]["currentModelId"] = current
    for model in available if isinstance(available, list) else ():
        if isinstance(model, dict) and all(isinstance(model.get(key), str) and model[key]
                                          for key in ("modelId", "name")):
            menu["models"]["availableModels"].append({key: model[key] for key in ("modelId", "name")})
    for field in ("model", "thought_level", "mode"):
        option = _option(result, field)
        if option is not None and isinstance(current := option.get("currentValue"), str) and current:
            choices = []
            for choice in _choices(option):
                entry = {"value": choice["value"]}
                if isinstance(choice.get("name"), str):
                    entry["name"] = choice["name"]
                choices.append(entry)
            menu["configOptions"].append({"id": field, "currentValue": current, "options": choices})
    return menu


def match_agy_catalog(models, auth):
    """Attach dispatch arguments only where CLI and ACP menus agree uniquely."""
    items = [{key: value for key, value in item.items() if key not in {
        "dispatch", "combination_dispatch",
    }} for item in models["items"]]
    menu = auth.get("menu") if auth.get("status") == "authenticated" else None
    if menu is None:
        return {**models, "items": items,
                "limitations": [*models["limitations"], "acp_menu_unavailable"]}
    model_option = _option(menu, "model") or {}
    families = list(_choices(model_option))
    efforts = list(_choices(_option(menu, "thought_level") or {}))
    native_models = menu["models"]
    native_matches = {}
    for row in native_models["availableModels"]:
        pair = combination_settings(native_models, families, efforts, model_option.get("currentValue"), row["modelId"])
        if pair is not None:
            native_matches.setdefault(pair, []).append(row)
    unique = {rows[0]["modelId"]: (rows[0]["name"], pair)
              for pair, rows in native_matches.items() if len(rows) == 1}
    for item in items:
        identifier = item["combination_id"]
        match = unique.get(identifier)
        if match is None or item.get("conflicting_names") or match[0] != item["display_name"]:
            continue
        model, effort = match[1]
        item["dispatch"] = {"provider": "agy", "model": model, "reasoning_effort": effort}
        item["combination_dispatch"] = {"provider": "agy", "model": identifier}
    limitations = list(models["limitations"])
    if any("dispatch" not in item for item in items):
        limitations.append("unmatched_combinations_display_only")
    return {**models, "items": items, "limitations": limitations,
            "acp_observed_at": auth["observed_at"]}


def _check_agy_session(rpc, workspace):
    init_reply = rpc("initialize", {
        "protocolVersion": 1, "clientInfo": {"name": "agent-chancery", "version": __version__},
        "clientCapabilities": {},
    })
    initialized = _dict(init_reply.get("result"))
    version = initialized.get("protocolVersion")
    if "error" in init_reply or type(version) is not int or version != 1:
        return {"status": "error", "reason": "acp_initialization_unconfirmed"}
    opened = rpc("session/new", {"cwd": workspace, "mcpServers": []})
    if "error" in opened:
        if "result" not in opened and is_authentication_required(_dict(opened["error"])):
            return {"status": "auth_required", "observed_at": utc_now()}
        return {"status": "error", "reason": "acp_session_rejected"}
    result = _dict(opened.get("result"))
    session = result.get("sessionId")
    if not isinstance(session, str) or not session:
        return {"status": "error", "reason": "acp_session_unconfirmed"}
    observation = {"status": "authenticated", "menu": _agy_menu(result), "observed_at": utc_now()}
    if supports_session_method(_dict(initialized.get("agentCapabilities")), "close"):
        try:
            closed = rpc("session/close", {"sessionId": session})
            if "error" in closed or not isinstance(closed.get("result"), dict):
                observation["limitation"] = "acp_close_unconfirmed"
        except (TimeoutError, NativeError):
            observation["limitation"] = "acp_close_unconfirmed"
    return observation


def probe_agy_auth(binary, *, env=None, cwd=None, timeout=AGY_AUTH_SECONDS):
    """Check whether an isolated agy ACP session opens without an LLM prompt."""
    observation = {"source": _AGY_AUTH_SOURCE, "observed_at": utc_now()}
    if timeout <= 0:
        return {**observation, "status": "timeout"}
    final_deadline = monotonic() + timeout
    deadline = final_deadline - min(0.5, timeout / 4)
    response_ready = Condition()
    expected = 0
    reply = None
    eof = False
    overflow = False

    def receive(raw, message):
        nonlocal eof, reply
        with response_ready:
            if raw is None:
                eof = True
            elif (message is not None and message.get("jsonrpc") == "2.0" and "method" not in message
                  and type(message.get("id")) is int and message["id"] == expected and reply is None):
                reply = message, monotonic()
            response_ready.notify()

    def oversized(_):
        nonlocal overflow
        with response_ready:
            overflow = True
            response_ready.notify()

    def rpc(method, params):
        nonlocal expected, reply
        with response_ready:
            expected += 1
            reply = None
        transport.write_timeout = deadline - monotonic()
        if transport.write_timeout <= 0:
            raise TimeoutError
        try:
            transport.send(encode({"jsonrpc": "2.0", "id": expected, "method": method, "params": params}))
        except NativeError as error:
            if monotonic() >= deadline:
                raise TimeoutError from error
            raise
        with response_ready:
            if not response_ready.wait_for(lambda: reply is not None or eof or overflow,
                                           max(0, deadline - monotonic())):
                raise TimeoutError
            if overflow or reply is None:
                raise NativeError("agy probe did not receive a complete ACP response")
            message, received_at = reply
            if received_at > deadline:
                raise TimeoutError
            return message

    try:
        workspace = str(Path.cwd() if cwd is None else Path(cwd).resolve())
        with TemporaryDirectory(prefix="chancery-agy-auth-") as native_state:
            transport = Transport([binary, "acp", "--stdio", "--gemini_dir", native_state], workspace,
                                  clean_child_env(env), receive, on_overflow=oversized, retain_stderr=False)
            try:
                transport.start()
                observation.update(_check_agy_session(rpc, workspace))
            finally:
                resource = transport.shutdown(timeout=max(0.1, final_deadline - monotonic()), disposable_probe=True)
                if resource["process_started"] and not resource["resources_released"]:
                    observation["limitation"] = "process_cleanup_unconfirmed"
    except TimeoutError:
        return {**observation, "status": "timeout"}
    except (NativeError, OSError, ValueError):
        return {**observation, "status": "error", "reason": "acp_probe_incomplete"}
    return observation


def _within_age(stamp, seconds):
    if not isinstance(stamp, str):
        return False
    try:
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(stamp)).total_seconds()
    except (TypeError, ValueError):
        return False
    return 0 <= age < seconds


class AgyProbes:
    """Coordinate explicit menu and auth probes in the service's private state root."""

    def __init__(self, state, route, *, env=None, cwd=None):
        self.path = route.path
        self.identity = program_file_identity(route.path) if route.path is not None else None
        self.cwd = Path.cwd() if cwd is None else Path(cwd).resolve()
        self.env = clean_child_env(env)
        # Hash the relevant child configuration, leaving credentials and paths
        # out of the shared observations and lock names.
        context = {name: value for name, value in self.env.items()
                   if name.startswith(("GEMINI_", "GOOGLE_GEMINI_"))
                   or name.upper() in _AGY_CONTEXT_ENV}
        self.key = fingerprint([state.state_root_id, route.entry_id, self.path, self.identity, str(self.cwd), context])
        self.directory = state.root / "locks"

    def _path(self, kind, extension):
        return self.directory / f"agy-{kind}-{self.key}.{extension}"

    def read(self, kind):
        if self.identity is None:
            return {}
        path = self._path(kind, "json")
        try:
            with os.fdopen(_open_private(path, os.O_RDONLY), "r", encoding="utf-8") as source:
                return _dict_json(source.read())
        except FileNotFoundError:
            return {}

    def _save(self, kind, observation):
        temp = None
        try:
            with NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.directory,
                                    prefix=".agy-probe-", delete=False) as target:
                temp = Path(target.name)
                target.write(dumps(observation))
            temp.replace(self._path(kind, "json"))
        finally:
            if temp is not None:
                temp.unlink(missing_ok=True)

    def run(self, kind, *, timeout, force=False, on_probe=None):
        if self.identity is None:
            return {}
        ttl = AGY_AUTH_TTL_SECONDS if kind == "auth" else AGY_MENU_TTL_SECONDS
        saved = self.read(kind)
        if not force and _within_age(saved.get("attempted_at"), ttl):
            return saved
        fd = _open_private(self._path(kind, "lock"), os.O_RDWR | os.O_CREAT)
        try:
            if not _flock_try(fd):
                return self.read(kind) or {"attempt": {"status": "pending"}}
            saved = self.read(kind)
            if not force and _within_age(saved.get("attempted_at"), ttl):
                return saved
            if program_file_identity(self.path) != self.identity:
                return {}
            # Publish the attempt before starting a child, so even a service
            # exit during the probe keeps the cooldown visible to other readers.
            self._save(kind, {**saved, "attempted_at": utc_now(), "attempt": {"status": "pending"}})
            probe = probe_agy_auth if kind == "auth" else probe_agy_models
            result = {}
            try:
                result = probe(self.path, env=self.env, cwd=self.cwd, timeout=timeout)
            finally:
                if on_probe is not None:
                    on_probe((kind, result))
            if program_file_identity(self.path) != self.identity:
                return {}
            status = result["status"]
            evidence = saved.get("evidence")
            if status in {"authenticated", "auth_required", "observed"}:
                evidence = result
            elif kind == "menu" and status == "empty":
                evidence = None
            observed = {"attempted_at": utc_now(), "attempt": result, "evidence": evidence}
            self._save(kind, observed)
            return observed
        finally:
            os.close(fd)


def _probe_auth(route, env, deadline):
    auth = {"status": "unknown"}
    try:
        if route.family == "codex":
            result_data = _bounded_run([route.path, "login", "status"], env, deadline, 4)
            auth = codex_auth(result_data)
        elif route.family == "claude":
            result_data = _bounded_run([route.path, "auth", "status", "--json"], env, deadline, 4)
            auth = claude_auth(result_data)
        elif route.family == "kimi":
            auth = _kimi_web(route, env, min(deadline - 0.5, monotonic() + 10))
        elif route.family == "agy":
            auth = probe_agy_auth(route.path, env=env, timeout=min(AGY_AUTH_SECONDS, deadline - monotonic()))
            return auth, auth["status"] == "timeout"
    except (subprocess.TimeoutExpired, TimeoutError):
        return None, True
    except (OSError, ValueError, http.client.HTTPException):
        pass
    return auth, False


def probe_route(route, env, deadline, *, mode, state=None):
    if deadline <= monotonic():
        return Probe(None, "timeout", None)
    if route.path is None:
        return Probe(None, "missing", None)
    identity = program_file_identity(route.path) if route.family == "agy" else None
    child_env = _child_env(route, env)
    auth, auth_timed_out = None, False
    # A slow version command must leave time for the independent auth probe.
    active = (mode in {"cli_probe", "agy_refresh"} if route.family == "agy"
              else mode != "service_start" and not (mode == "dry_run" and route.family == "kimi"))
    if active and path_failure(route.path) is None:
        if route.family == "agy" and state is not None:
            probes = AgyProbes(state, route, env=child_env)
            result = probes.run("auth", timeout=min(AGY_AUTH_SECONDS, deadline - monotonic()))
            attempt = result.get("attempt") or {}
            auth_timed_out = attempt.get("status") == "timeout"
            auth = attempt if auth_timed_out else result.get("evidence")
            identity = probes.identity
        else:
            auth, auth_timed_out = _probe_auth(route, child_env, deadline)
    version, result, started = _version(
        route.path, child_env, deadline, VERSION_SECONDS if mode == "service_start" else PROBE_SECONDS,
    )
    return Probe(version, result, auth, auth_timed_out, started_on_timeout=started, executable_identity=identity)


def gather(routes, *, env=None, mode, cc_switch=False, state=None):
    env = clean_child_env(env)
    deadline = monotonic() + (VERSION_SECONDS if mode == "service_start" else PROBE_SECONDS)
    observed_at = utc_now()
    with ThreadPoolExecutor(max_workers=len(routes) + int(cc_switch)) as executor:
        programs = {family: executor.submit(probe_route, route, env, deadline, mode=mode,
                                           **({"state": state} if family == "agy" and state is not None else {}))
                    for family, route in routes.items()}
        cards = executor.submit(read_cards, timeout=PROBE_SECONDS - 0.5) if cc_switch else None
        return observed_at, {name: value.result() for name, value in programs.items()}, cards.result() if cards else None


def _consent(db):
    return tuple(db.execute("SELECT cc_switch_consent,consent_version FROM v025_settings").fetchone())


def _change_consent(db, choice, version):
    db.execute(
        "UPDATE v025_settings SET cc_switch_consent=?,consent_version=?,consent_at=?,"
        "cc_switch_status=NULL,cc_switch_reason=NULL,cc_switch_observed_at=NULL",
        (choice, version, utc_now()),
    )
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='v025_cc_switch_versions'").fetchone():
        db.execute("DELETE FROM v025_cc_switch_versions WHERE singleton=1")


def _clear_cards(state, expected):
    after = ""
    while True:
        with state.read() as db:
            rows = db.execute("""
                SELECT entry_id,length(CAST(cards_json AS BLOB)) AS card_bytes FROM v025_agent_entry
                WHERE entry_id>? AND cards_json IS NOT NULL ORDER BY entry_id LIMIT ?
                """, (after, MAX_ROWS)).fetchall()
        if not rows:
            return True
        pending = [(entry_id, encoded_size(entry_id) + card_bytes) for entry_id, card_bytes in rows]
        with state.write() as db:
            if _consent(db) != expected:
                return False
            budget = WriteBudget()
            for entry_id, size in pending:
                fits = budget.add(1, size)
                if not fits and budget.rows:
                    break
                db.execute("UPDATE v025_agent_entry SET cards_json=NULL WHERE entry_id=? AND cards_json IS NOT NULL",
                           (entry_id,))
                after = entry_id
                # Old inventories could store a full card list in a single row.
                if not fits:
                    break


def consent_snapshot(state, choice):
    if choice == "no":
        with state.write() as db:
            consent, version = _consent(db)
            if consent != "no":
                version += 1
                _change_consent(db, choice, version)
        _clear_cards(state, (choice, version))
        return False, version

    while True:
        with state.read() as db:
            consent, version = _consent(db)
        if choice != "yes" or consent == "yes":
            return consent == "yes" and choice != "ask", version
        # Regrant only after all old cards are gone from the disabled version.
        # Probes cannot write card data while consent is disabled.
        expected = consent, version
        if not _clear_cards(state, expected):
            continue
        with state.write() as db:
            if _consent(db) == expected:
                _change_consent(db, choice, version + 1)
                return True, version + 1


def _record_launch(db, route, started_at):
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='v025_program_launch_observation'").fetchone():
        db.execute(PROGRAM_LAUNCH_DDL)
    db.execute("INSERT INTO v025_program_launch_observation VALUES (?,?,?) "
               "ON CONFLICT(entry_id,path) DO UPDATE SET started_at=max(started_at,excluded.started_at)",
               (route.entry_id, route.path, started_at))


def _record_version(db, route, probe, source, observed_at, before, *, file_identity=None):
    if file_identity is not None and not _same_program_file(before, file_identity):
        before = None
    if before is not None and before["source"] != "service_start" and source == "service_start":
        # Connection-local observations never replace a full terminal probe.
        return
    same_scope = before is not None and (before["source"] == "service_start") == (source == "service_start")
    last_attempt = before["version_attempt_at"] if same_scope else ""
    known_at = version_observed_at(before) if before is not None else None
    if probe.timed_out:
        if before is None or (not same_scope and probe.started_on_timeout):
            put_program(db, route, None, "version_failed", source, "", attempted_at=observed_at, stale=True,
                        file_identity=file_identity)
        elif observed_at >= before["version_attempt_at"]:
            # A pre-launch timeout updates the attempt, regardless of the saved verdict.
            db.execute("UPDATE v025_program_observation SET observed_at=?,stale=1,version_attempt_at=? "
                       "WHERE entry_id=? AND path=?",
                       (known_at or "", observed_at, route.entry_id, route.path))
        if before is not None and known_at is None and before["observed_at"]:
            # Preserve the older encoding for a started child when replacing its attempt.
            _record_launch(db, route, before["observed_at"])
        if probe.started_on_timeout:
            _record_launch(db, route, observed_at)
    elif observed_at >= last_attempt:
        put_program(db, route, probe.version, probe.probe, source, observed_at, file_identity=file_identity)
    elif observed_at > (known_at or ""):
        # A later timeout may have finished while this probe was still running.
        if known_at is None and before["observed_at"]:
            _record_launch(db, route, before["observed_at"])
        put_program(db, route, probe.version, probe.probe, source, observed_at, attempted_at=last_attempt, stale=True,
                    file_identity=file_identity)


def _record_program(db, route, probe, source, observed_at):
    if route.path is None:
        return
    before = _program_observation(db, route)
    identity = probe.executable_identity
    if route.family == "agy" and program_file_identity(route.path) != identity:
        return
    _record_version(db, route, probe, source, observed_at, before, file_identity=identity)
    if route.family == "agy" and not _same_program_file(before, identity):
        if before is not None:
            db.execute("UPDATE v025_program_observation SET auth_json=NULL,auth_stale=0,auth_attempt_at=NULL "
                       "WHERE entry_id=? AND path=?", (route.entry_id, route.path))
        before = None
    last_attempt = (before["auth_attempt_at"] or "") if before is not None else ""
    observed_at = (probe.auth or {}).get("observed_at", observed_at)
    if probe.auth_timed_out:
        if observed_at >= last_attempt:
            db.execute("UPDATE v025_program_observation SET auth_stale=1,auth_attempt_at=? "
                       "WHERE entry_id=? AND path=?", (observed_at, route.entry_id, route.path))
    elif probe.auth is not None:
        prior = _dict_json(before["auth_json"]) if before is not None and before["auth_json"] else {}
        if observed_at < (prior.get("observed_at") or "") or (route.family == "agy" and
                observed_at == prior.get("observed_at")):
            return
        if prior and any(prior.get(key) != probe.auth.get(key) for key in ("status", "method", "native_status")):
            mark_alias_stale(db, route.entry_id)
        auth = {"source": "terminal", **probe.auth, "observed_at": observed_at, "path": route.path, "home": route.home}
        db.execute("UPDATE v025_program_observation SET auth_json=?,auth_stale=?,auth_attempt_at=? "
                   "WHERE entry_id=? AND path=?",
                   (dumps(auth), int(observed_at < last_attempt), max(observed_at, last_attempt), route.entry_id, route.path))


def _prepare_cards(routes, result, observed_at):
    if result is None:
        return None
    versions = version_observations(result)
    details = {key: result[key] for key in ("status", "reason", "before", "after") if key in result} | versions
    cards = {}
    for family, route in routes.items():
        value = [card for card in result["cards"] if card["app_type"] == family] if result["status"] == "ok" else "unknown"
        current = current_card_ids(value) if isinstance(value, list) else None
        cards[route.entry_id] = (dumps(observation(value, "cc_switch", observed_at)), current)
    return details, versions, cards


def _record_cards(db, prepared, observed_at, consent_version):
    if prepared is None:
        return None
    settings = db.execute("SELECT * FROM v025_settings").fetchone()
    previous = settings["cc_switch_observed_at"]
    if (settings["consent_version"] != consent_version
            or settings["cc_switch_consent"] != "yes" or (previous and observed_at < previous)):
        return
    details, versions, cards = prepared
    db.execute("UPDATE v025_settings SET cc_switch_status=?,cc_switch_reason=?,cc_switch_observed_at=?",
               (details["status"], details.get("reason"), observed_at))
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='v025_cc_switch_versions'").fetchone():
        db.execute(CC_SWITCH_VERSIONS_DDL)
    db.execute("INSERT OR REPLACE INTO v025_cc_switch_versions "
               "(singleton,observed_at,app_version,build_version,user_version) VALUES (1,?,?,?,?)",
               (observed_at, *(versions.get(key) for key in VERSION_FIELDS)))
    for entry_id, (encoded, current) in cards.items():
        prior = db.execute("SELECT cards_json FROM v025_agent_entry WHERE entry_id=?", (entry_id,)).fetchone()[0]
        prior_cards = _dict_json(prior).get("value") if prior else None
        before = current_card_ids(prior_cards) if isinstance(prior_cards, list) else None
        if details["status"] == "ok":
            if isinstance(prior_cards, list) and (before is None or before != current):
                mark_alias_stale(db, entry_id)
        else:
            if isinstance(prior_cards, list) and (
                before is None or before and details.get("reason") in (
                    "incompatible_providers_columns", "incompatible_card_values", "conflicting_current_cards",
                )
            ):
                mark_alias_stale(db, entry_id)
        db.execute("UPDATE v025_agent_entry SET cards_json=? WHERE entry_id=?",
                   (encoded, entry_id))
    return details


def _stale_prior_aliases(state, route, observed_at, *, timeout):
    after = ""
    while True:
        with state.read() as db:
            rows = db.execute("""
                SELECT entry_id,alias_json,json_set(alias_json,'$.stale',json('true')) FROM v025_agent_entry
                WHERE entry_id>? AND family=? AND entry_id!=? AND observed_at<?
                  AND alias_json IS NOT NULL AND json_extract(alias_json,'$.stale') IS NOT 1
                  AND coalesce(json_extract(alias_json,'$.confirmed_at'),
                               json_extract(alias_json,'$.observed_at'),'')<=?
                ORDER BY entry_id LIMIT ?
                """, (after, route.family, route.entry_id, observed_at, observed_at, MAX_ROWS)).fetchall()
        if not rows:
            return
        pending = [(entry_id, alias, stale, encoded_size(entry_id, alias, stale, observed_at))
                   for entry_id, alias, stale in rows]
        with state.write(timeout=timeout) as db:
            if db.execute("""
                SELECT 1 FROM v025_agent_entry WHERE entry_id=? AND observed_at=? AND last_program_path IS ?
                """, (route.entry_id, observed_at, route.path)).fetchone() is None:
                return
            budget = WriteBudget()
            for entry_id, alias, stale, size in pending:
                fits = budget.add(1, size)
                if not fits and budget.rows:
                    break
                db.execute("""
                    UPDATE v025_agent_entry SET alias_json=?
                    WHERE entry_id=? AND observed_at<? AND alias_json=?
                    """, (stale, entry_id, observed_at, alias))
                after = entry_id
                # Preserve an existing alias document as one compare-and-set.
                if not fits:
                    break


def record_probes(state, routes, programs, observed_at, *, source, cards=None, consent_version=None, timeout=None):
    previous_routes = []
    prepared_cards = _prepare_cards(routes, cards, observed_at) if source != "service_start" else None
    published = None
    with state.write(timeout=timeout) as db:
        for family, route in routes.items():
            probe = programs.get(family)
            put_entry(db, route, observed_at, observed_program=probe is not None)
            if probe is None:
                continue
            before = db.execute("SELECT observed_at,last_program_path FROM v025_agent_entry WHERE entry_id=?",
                                (route.entry_id,)).fetchone()
            if source != "service_start" and observed_at >= before["observed_at"]:
                if before["last_program_path"] != route.path:
                    mark_alias_stale(db, route.entry_id)
                db.execute(
                    "UPDATE v025_agent_entry SET last_program_path=?,observed_at=?,source=? WHERE entry_id=?",
                    (route.path, observed_at, route.source, route.entry_id),
                )
                previous_routes.append(route)
            _record_program(db, route, probe, source, observed_at)
        if source != "service_start":
            db.execute(
                "UPDATE v025_settings SET inventory_created_at=coalesce(inventory_created_at,?),"
                "last_probe_at=max(coalesce(last_probe_at,''),?)", (observed_at, observed_at),
            )
            published = _record_cards(db, prepared_cards, observed_at, consent_version)
    for route in previous_routes:
        _stale_prior_aliases(state, route, observed_at, timeout=timeout)
    return published


@contextmanager
def service_probe_storage(state, routes, programs, observed_at):
    """Persist connection probes without waiting for a writer on the startup path."""
    def record(timeout):
        record_probes(state, routes, programs, observed_at, source="service_start", timeout=timeout)

    try:
        record(0)
    except (OSError, sqlite3.Error) as exc:
        if not write_busy(exc):
            raise RuntimeError(f"Could not store startup program probes: {exc}. Check the state store and reconnect.") from exc
    else:
        yield
        return

    stopped = Event()

    def publish():
        while not stopped.is_set():
            try:
                record(0.25)
                return
            except (OSError, RuntimeError, sqlite3.Error) as exc:
                if not write_busy(exc):
                    logging.getLogger(__name__).error("Could not store deferred startup program probes: %s", exc)
                    return
                stopped.wait(0.05)

    worker = Thread(target=publish, name="chancery-startup-probes", daemon=True)
    worker.start()
    try:
        yield
    finally:
        stopped.set()
        worker.join()


def refresh_inventory(state, routes, *, choice, source, env=None):
    allowed, version = consent_snapshot(state, choice)
    observed_at, programs, cards = gather(routes, env=env, mode=source, cc_switch=allowed, state=state)
    store_source = "cli_probe" if source == "agy_refresh" else source
    published = record_probes(state, routes, programs, observed_at, source=store_source,
                              cards=cards, consent_version=version)
    return programs, published
