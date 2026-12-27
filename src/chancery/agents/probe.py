"""Observe native programs and publish only whitelisted inventory facts."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime, timezone
import errno
import http.client
import io
import json
import logging
import os
from pathlib import Path
import re
import select
import socket
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import time
from time import monotonic, sleep
from threading import Condition, Event, Thread
from uuid import uuid4

from chancery import __version__
from chancery.providers import ADAPTED_EXECUTORS, CALLER_HOSTS, CC_SWITCH_APP_TYPES
from chancery.common import dumps, fingerprint, utc_now
from chancery.native import NativeError, Transport, encode, grok
from chancery.native.adapter import _choices, _option, grok_menu
from chancery.native.agy import combination_settings, is_authentication_required, supports_session_method
from chancery.native.env import clean_child_env
from chancery.native.process import process_group_absent, stop_probe_group
from chancery.state.modeb_schema import dump_json, load_json, read_meta
from chancery.state.modeb_store import AuditCall, ModeBError

from . import (
    MODEB_INVENTORY_CONFIG, _modeb_inventory_settings, _modeb_us, _modeb_user_field,
    _set_modeb_user_field, observation,
)
from .cc_switch import current_card_ids, read_cards, version_observations
from .quota import QuotaResult, parse_agy_quota, parse_kimi_quota
from .routes import path_failure, program_file_identity


PROBE_SECONDS = 20
VERSION_SECONDS = 2
AGY_AUTH_SECONDS = 15
AGY_AUTH_TTL_SECONDS = 30
AGY_MENU_TTL_SECONDS = 30
AGY_MENU_SECONDS = 20
AGY_QUOTA_SECONDS = 25.0
KIMI_QUOTA_SECONDS = 20.0
KIMI_READY_SECONDS = 15.0
AGY_ADMISSION_MENU_SECONDS = 15
QUOTA_RESPONSE_BYTES = 64 * 1024
_AGY_CONTEXT_ENV = {
    "HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME",
    "GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_CLOUD_PROJECT", "GOOGLE_CLOUD_LOCATION",
    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
    "SSL_CERT_FILE", "SSL_CERT_DIR", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS",
}
_AGY_AUTH_SOURCE = "agy_acp_session_new"
EXEC_ERRORS = {getattr(errno, name) for name in (
    "EACCES", "EPERM", "ENOENT", "ENOTDIR", "ENOEXEC", "ELOOP", "ETXTBSY",
    "EBADEXEC", "EBADARCH", "ESHLIBVERS", "EBADMACHO",
) if hasattr(errno, name)}
VERSION_LINE = re.compile(
    r"grok \d+\.\d+\.\d+(?:[-+][A-Za-z0-9.-]{1,40})?(?: \([A-Za-z0-9., _+-]{1,60}\))?(?: \[unified\])?|"
    r"(?:(?:codex(?:-cli)?|dsh|DeepSeek Harness|claude|Claude Code|kimi|Kimi(?: Code)?(?: CLI)?|agy)"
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
    except (ValueError, UnicodeError, RecursionError):
        return {}
    return result if isinstance(result, dict) else {}


def _dict(value):
    return value if isinstance(value, dict) else {}


def _child_env(route, env):
    env = clean_child_env(env)
    if route.family == "agy":
        return env
    if route.family == "grok":
        return grok.grok_env(env, home=route.home)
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
    if route.family not in CALLER_HOSTS and route.family not in ADAPTED_EXECUTORS:
        return False, "adapter_unavailable"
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


class _QuotaProbeError(Exception):
    pass


def _kimi_ready(stream, port, deadline, *, strict=False):
    pending = b""
    received = 0
    poller = select.poll()
    poller.register(stream, select.POLLIN)
    while len(pending) < QUOTA_RESPONSE_BYTES:
        if not poller.poll(max(1, int(_time_left(deadline) * 1000))):
            raise TimeoutError
        data = os.read(stream.fileno(), 4096)
        if not data:
            return None
        received += len(data)
        pending += data
        if strict and received > QUOTA_RESPONSE_BYTES:
            raise _QuotaProbeError("response_too_large")
        while b"\n" in pending:
            line, pending = pending.split(b"\n", 1)
            message = _dict_json(line)
            token = message.get("token")
            if (message.get("origin") == f"http://127.0.0.1:{port}"
                    and isinstance(token, str) and 0 < len(token) <= 1024 and token.isascii()
                    and token.isprintable() and (not strict or " " not in token)):
                return token
            if strict and "origin" in message:
                reason = "invalid_response" if message["origin"] == f"http://127.0.0.1:{port}" else "route_mismatch"
                raise _QuotaProbeError(reason)
    if strict:
        raise _QuotaProbeError("response_too_large")
    return None


def _reap_quota_child(child, deadline):
    signal_denied = False
    try:
        # Retire the group while its leader still identifies the private session.
        stop_probe_group(child)
    except PermissionError:
        # The macOS sandbox can deny a signal to a group containing only a zombie.
        signal_denied = True
    finally:
        child.stdout.close()
        try:
            child.wait(timeout=max(0, deadline - monotonic()))
        except subprocess.TimeoutExpired:
            raise _QuotaProbeError("cleanup_failed") from None
    if signal_denied and not process_group_absent(child.pid):
        raise _QuotaProbeError("cleanup_failed")
    return child.returncode


@contextmanager
def _kimi_web_process(route, env, *, dispose_by=None):
    try:
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            port = reserved.getsockname()[1]
    except OSError:
        if dispose_by is not None:
            raise _QuotaProbeError("transport_error") from None
        raise
    argv = [route.path, "web", "--host", "127.0.0.1", "--port", str(port), "--json"]
    options = {"start_new_session": True} if dispose_by is not None else {}
    try:
        process = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                   stderr=subprocess.DEVNULL, env=env, **options)
    except OSError as error:
        if dispose_by is not None and error.errno in EXEC_ERRORS:
            raise _QuotaProbeError("program_unavailable") from None
        raise
    if dispose_by is not None:
        try:
            yield process, port
        finally:
            try:
                _reap_quota_child(process, dispose_by)
            except (OSError, ValueError):
                raise _QuotaProbeError("cleanup_failed") from None
        return
    with process:
        try:
            yield process, port
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    process.kill()


def _time_left(deadline):
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError
    return remaining


class _DeadlineHTTPStream(io.RawIOBase):
    """Apply one deadline even when HTTP headers or body arrive in small pieces."""

    def __init__(self, sock, deadline):
        super().__init__()
        self.sock = sock
        self.deadline = deadline

    def makefile(self, mode):
        return io.BufferedReader(self)

    def readable(self):
        return True

    def readinto(self, buffer):
        self.sock.settimeout(_time_left(self.deadline))
        return self.sock.recv_into(buffer)


@contextmanager
def _kimi_http(process, port, ready_deadline, *, quota_deadline=None):
    token = _kimi_ready(process.stdout, port, ready_deadline, strict=quota_deadline is not None)
    if not token:
        yield None
        return
    if quota_deadline is None:
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=_time_left(ready_deadline))
        try:
            yield connection, token
        finally:
            connection.close()
        return
    deadline = min(quota_deadline, monotonic() + 5)
    with socket.create_connection(("127.0.0.1", port), timeout=_time_left(deadline)) as sock:
        sock.settimeout(_time_left(deadline))
        sock.sendall(
            f"GET /api/v1/oauth/usage HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
            f"Authorization: Bearer {token}\r\nConnection: close\r\n\r\n".encode("ascii")
        )
        with http.client.HTTPResponse(_DeadlineHTTPStream(sock, deadline)) as reply:
            reply.begin()
            yield reply, deadline


def _kimi_web(route, env, deadline):
    with _kimi_web_process(route, env) as (process, port):
        with _kimi_http(process, port, deadline) as ready:
            body = {}
            if ready is not None:
                connection, token = ready
                connection.request("GET", "/api/v1/auth", headers={"Authorization": f"Bearer {token}"})
                reply = connection.getresponse()
                body = _dict_json(reply.read(65536)) if reply.status == 200 else {}
            data = body.get("data")
            if body.get("code") == 0 and isinstance(data, dict):
                return kimi_auth(data)
            return {"status": "unknown"}


def probe_kimi_quota(route, *, env=None, timeout=KIMI_QUOTA_SECONDS):
    timeout = min(timeout, KIMI_QUOTA_SECONDS)
    deadline = monotonic() + timeout
    io_deadline = deadline - min(1.0, timeout / 5)
    ready_deadline = min(io_deadline, monotonic() + KIMI_READY_SECONDS)
    probed = False
    try:
        _time_left(ready_deadline)
        with _kimi_web_process(route, _child_env(route, env), dispose_by=deadline) as (process, port):
            probed = True
            with _kimi_http(process, port, ready_deadline, quota_deadline=io_deadline) as ready:
                if ready is None:
                    return QuotaResult(reason="invalid_response")
                reply, http_deadline = ready
                if reply.status != 200:
                    return QuotaResult(reason="auth_required" if reply.status in (401, 403) else "invalid_response")
                if reply.length is not None and reply.length > QUOTA_RESPONSE_BYTES:
                    raise _QuotaProbeError("response_too_large")
                raw = reply.read(QUOTA_RESPONSE_BYTES + 1)
                _time_left(http_deadline)
                if len(raw) > QUOTA_RESPONSE_BYTES:
                    raise _QuotaProbeError("response_too_large")
                snapshot = parse_kimi_quota(reply.status, _dict_json(raw), utc_now())
                return QuotaResult(snapshot) if snapshot is not None else QuotaResult(reason="invalid_response")
    except _QuotaProbeError as error:
        return QuotaResult(reason=str(error), probed=probed)
    except TimeoutError:
        return QuotaResult(reason="timeout", probed=probed)
    except (OSError, ValueError, http.client.HTTPException):
        return QuotaResult(reason="transport_error", probed=probed)


def _quota_stdout(stream, deadline):
    raw = bytearray()
    poller = select.poll()
    poller.register(stream, select.POLLIN)
    while len(raw) <= QUOTA_RESPONSE_BYTES:
        if not poller.poll(max(1, int(_time_left(deadline) * 1000))):
            raise TimeoutError
        part = os.read(stream.fileno(), min(4096, QUOTA_RESPONSE_BYTES + 1 - len(raw)))
        if not part:
            return raw
        raw.extend(part)
    raise _QuotaProbeError("response_too_large")


def _wait_for_quota_exit(child, deadline):
    """Observe the exit while the unreaped leader still reserves its process group ID."""
    if hasattr(os, "waitid"):
        while os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is None:
            sleep(min(0.01, _time_left(deadline)))
        return

    # macOS Python exposes kqueue. Registering an already exited child yields ESRCH.
    queue = select.kqueue()
    try:
        watch = select.kevent(child.pid, filter=select.KQ_FILTER_PROC,
                              flags=select.KQ_EV_ADD | select.KQ_EV_ONESHOT, fflags=select.KQ_NOTE_EXIT)
        events = queue.control([watch], 1, _time_left(deadline))
        if not events:
            raise TimeoutError
        event = events[0]
        if event.flags & select.KQ_EV_ERROR and event.data != errno.ESRCH:
            raise OSError(event.data, os.strerror(event.data))
    finally:
        queue.close()


def probe_agy_quota(binary, *, env=None, cwd=None, timeout=AGY_QUOTA_SECONDS):
    timeout = min(timeout, AGY_QUOTA_SECONDS)
    deadline = monotonic() + timeout
    io_deadline = deadline - min(1.0, timeout / 5)
    child = None
    result = None
    try:
        _time_left(io_deadline)
        child = subprocess.Popen(
            [binary, "usage", "--json"], env=clean_child_env(env), cwd=cwd, start_new_session=True,
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
        raw = _quota_stdout(child.stdout, io_deadline)
        _wait_for_quota_exit(child, io_deadline)
    except _QuotaProbeError as error:
        result = QuotaResult(reason=str(error), probed=child is not None)
    except (TimeoutError, subprocess.TimeoutExpired):
        result = QuotaResult(reason="timeout", probed=child is not None)
    except (OSError, ValueError):
        result = QuotaResult(reason="transport_error" if child is not None else "program_unavailable",
                             probed=child is not None)
    finally:
        if child is not None:
            try:
                status = _reap_quota_child(child, deadline)
            except (_QuotaProbeError, OSError, ValueError):
                result = QuotaResult(reason="cleanup_failed")
    if result is not None:
        return result
    snapshot = parse_agy_quota(status, _dict_json(raw), utc_now())
    if snapshot is not None:
        return QuotaResult(snapshot)
    return QuotaResult(reason="invalid_response" if status == 0 else "transport_error")


def probe_agy_models(binary, *, env=None, cwd=None, timeout=AGY_MENU_SECONDS):
    """Observe agy's public CLI menu. The labels alone do not select ACP options."""
    observation = {"source": "agy_models_cli", "observed_at": utc_now(), "items": [],
                   "limitations": ["execution_availability_unverified"]}
    try:
        child = subprocess.Popen(
            [binary, "models"], env=clean_child_env(env), cwd=cwd, start_new_session=True,
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
        try:
            stdout, _ = child.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                _reap_quota_child(child, monotonic() + 1.0)
            except (_QuotaProbeError, OSError, ValueError):
                pass
            return {**observation, "status": "timeout"}
        finally:
            if child.stdout is not None and not child.stdout.closed:
                child.stdout.close()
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


def _check_acp_session(rpc, workspace, *, grok_probe):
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
    observation = {"status": "authenticated", "observed_at": utc_now()}
    if grok_probe:
        observation.update(menu=grok_menu(result),
                           accepts_unlisted_models=grok.accepts_unlisted(result.get("models")))
    else:
        observation["menu"] = _agy_menu(result)
    if grok_probe or supports_session_method(_dict(initialized.get("agentCapabilities")), "close"):
        try:
            closed = rpc("session/close", {"sessionId": session})
            if ("error" in closed or not isinstance(closed.get("result"), dict)
                    or grok_probe and not grok.close_confirmed(closed["result"])):
                observation["limitation"] = "acp_close_unconfirmed"
        except (TimeoutError, NativeError):
            observation["limitation"] = "acp_close_unconfirmed"
    return observation


def probe_agy_auth(binary, *, env=None, cwd=None, timeout=AGY_AUTH_SECONDS):
    return _probe_acp(binary, env=env, cwd=cwd, timeout=timeout, grok_probe=False)


def probe_grok_auth(binary, *, env=None, cwd=None, timeout=15):
    return _probe_acp(binary, env=grok.grok_env(env), cwd=cwd, timeout=timeout, grok_probe=True)


def _probe_acp(binary, *, env, cwd, timeout, grok_probe):
    """Read the native menu without an LLM prompt."""
    observation = {"source": "grok_acp_session_new" if grok_probe else _AGY_AUTH_SOURCE, "observed_at": utc_now()}
    if timeout <= 0:
        return {**observation, "status": "timeout"}
    final_deadline = monotonic() + timeout
    deadline = final_deadline - min(0.5, timeout / 4)
    response_ready = Condition()
    expected = 0
    expected_method = created = None
    reply = None
    eof = False
    overflow = False

    def receive(raw, message):
        nonlocal eof, reply, created
        with response_ready:
            if raw is None:
                eof = True
            elif (message is not None and message.get("jsonrpc") == "2.0" and "method" not in message
                  and type(message.get("id")) is int and message["id"] == expected and reply is None):
                # Capture the ID even when the observation deadline has passed.
                if grok_probe and expected_method == "session/new" and "error" not in message:
                    session = _dict(message.get("result")).get("sessionId")
                    if isinstance(session, str) and session:
                        created = session
                reply = message, monotonic()
            response_ready.notify()

    def oversized(_):
        nonlocal overflow
        with response_ready:
            overflow = True
            response_ready.notify()

    def rpc(method, params):
        nonlocal expected, expected_method, reply
        with response_ready:
            expected += 1
            expected_method = method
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
            until = final_deadline if grok_probe and method == "session/new" else deadline
            if not response_ready.wait_for(lambda: reply is not None or eof or overflow,
                                           max(0, until - monotonic())):
                raise TimeoutError
            if overflow or reply is None:
                raise NativeError("ACP probe did not receive a complete ACP response")
            message, received_at = reply
            if received_at > deadline:
                raise TimeoutError
            return message

    try:
        workspace = str(Path.cwd() if cwd is None else Path(cwd).resolve())
        with nullcontext() if grok_probe else TemporaryDirectory(prefix="chancery-agy-auth-") as native_state:
            args = grok.grok_args("read-only", {}) if grok_probe else ["acp", "--stdio", "--gemini_dir", native_state]
            transport = Transport([binary, *args], workspace,
                                  clean_child_env(env), receive, on_overflow=oversized, retain_stderr=False)
            try:
                transport.start()
                observation.update(_check_acp_session(rpc, workspace, grok_probe=grok_probe))
            finally:
                resource = transport.shutdown(timeout=max(0.1, final_deadline - monotonic()), disposable_probe=True)
                if resource["process_started"] and not resource["resources_released"]:
                    observation["limitation"] = "process_cleanup_unconfirmed"
    except TimeoutError:
        observation.update(status="timeout")
    except (NativeError, OSError, ValueError):
        observation.update(status="error", reason="acp_probe_incomplete")
    finally:
        if created and not grok.delete_session(binary, created, origin="chancery_created", env=env):
            observation.update(status="error", reason="session_cleanup_unconfirmed")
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
        self.state = state
        self.path = route.path
        self.identity = program_file_identity(route.path) if route.path is not None else None
        self.cwd = Path.cwd() if cwd is None else Path(cwd).resolve()
        self.env = clean_child_env(env)
        # Hash the relevant child configuration, leaving credentials and paths
        # out of the shared observations and lock names.
        context = {name: value for name, value in self.env.items()
                   if name.startswith(("GEMINI_", "GOOGLE_GEMINI_"))
                   or name.upper() in _AGY_CONTEXT_ENV}
        root_id = state.generation.state_root_id
        scope = [root_id, route.entry_id, self.path, self.identity]
        # ACP authenticates a workspace session, while agy models lists the account menu.
        self.key = fingerprint([*scope, str(self.cwd), context])
        self._menu_key = fingerprint([*scope, context])

    def _key(self, kind):
        return self._menu_key if kind == "menu" else self.key

    def read(self, kind):
        if self.identity is None:
            return {}
        with self.state.read() as db:
            saved = read_meta(db, "inventory", f"probe/agy-{kind}-{self._key(kind)}")
        return saved["settings"] if saved else {}

    def _save(self, kind, observation, *, invocation=None, publish=True):
        attempted = datetime.fromisoformat(observation["attempted_at"]).timestamp()
        ttl = AGY_AUTH_TTL_SECONDS if kind == "auth" else AGY_MENU_TTL_SECONDS
        with self.state.write(notify=False) as tx:
            tx.put_meta("inventory", f"probe/agy-{kind}-{self._key(kind)}", {
                "v": 1, "provider": "agy", "status": observation["attempt"]["status"],
                "observed_us": int(attempted * 1_000_000), "cooldown_us": int((attempted + ttl) * 1_000_000),
                "settings": observation,
            })
            if invocation is not None:
                self._audit_attempt(tx, invocation, observation["attempt"]["status"], publish)

    @contextmanager
    def _lease(self, kind):
        lease = self.state.leases.try_acquire("host", f"agy-probe:{kind}:{self._key(kind)}")
        try:
            yield lease is not None
        finally:
            if lease is not None:
                lease.release()

    def run(self, kind, *, timeout, force=False, on_probe=None, before_probe=None):
        if self.identity is None:
            return {}
        ttl = AGY_AUTH_TTL_SECONDS if kind == "auth" else AGY_MENU_TTL_SECONDS
        saved = self.read(kind)
        if not force and _within_age(saved.get("attempted_at"), ttl):
            return saved
        with self._lease(kind) as acquired:
            if not acquired:
                return self.read(kind) or {"attempt": {"status": "pending"}}
            saved = self.read(kind)
            if not force and _within_age(saved.get("attempted_at"), ttl):
                return saved
            if program_file_identity(self.path) != self.identity or timeout <= 0:
                return {}
            invocation = None
            if before_probe is not None:
                before_probe()
            else:
                invocation = uuid4().hex
            # Publish the attempt before starting a child, so even a service
            # exit during the probe keeps the cooldown visible to other readers.
            initial = {**saved, "attempted_at": utc_now(), "attempt": {"status": "pending"}}
            self._save_attempt(kind, initial, invocation, publish=False)
            probe = probe_agy_auth if kind == "auth" else probe_agy_models
            result = {}
            started = monotonic()
            try:
                try:
                    result = probe(self.path, env=self.env, cwd=self.cwd, timeout=timeout)
                finally:
                    if result:
                        result = {**result, "elapsed_ms": round((monotonic() - started) * 1000, 3)}
                    if on_probe is not None:
                        on_probe((kind, result))
            except Exception:
                if invocation:
                    self._save_attempt(kind, {**initial, "attempt": {"status": "error"}}, invocation)
                raise
            if program_file_identity(self.path) != self.identity:
                if invocation:
                    self._save_attempt(kind, {**initial, "attempt": {"status": "error"}}, invocation)
                return {}
            status = result["status"]
            evidence = saved.get("evidence")
            if status in {"authenticated", "auth_required", "observed"}:
                evidence = result
            elif kind == "menu" and status == "empty":
                evidence = None
            observed = {"attempted_at": utc_now(), "attempt": result, "evidence": evidence}
            self._save_attempt(kind, observed, invocation)
            return observed

    def _save_attempt(self, kind, observation, invocation, *, publish=True):
        if invocation is None:
            self._save(kind, observation)
        else:
            self._save(kind, observation, invocation=invocation, publish=publish)

    @staticmethod
    def _audit_attempt(tx, invocation, status, publish):
        if not publish:
            tx.insert_call_audit(AuditCall(invocation, "agy-probe", "agent_catalog_probe", provider="agy",
                                          timing={"v": 1, "done_ns": time.time_ns()}))
        else:
            failure = status in ("timeout", "error", "empty", "auth_required")
            tx.publish_call_audit(invocation, {"v": 1, "stage": "catalog_probe", "code": status},
                                  classification="failure" if failure else None)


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
        elif route.family == "grok":
            auth = probe_grok_auth(route.path, env=env, timeout=deadline - monotonic())
            return auth, auth["status"] == "timeout"
        elif route.family == "agy":
            auth = probe_agy_auth(route.path, env=env, timeout=min(AGY_AUTH_SECONDS, deadline - monotonic()))
            return auth, auth["status"] == "timeout"
    except (subprocess.TimeoutExpired, TimeoutError):
        return None, True
    except (OSError, ValueError, http.client.HTTPException):
        pass
    return auth, False


def probe_route(route, env, deadline, *, mode, state=None, cwd=None):
    if route.family not in CALLER_HOSTS and route.family not in ADAPTED_EXECUTORS:
        return Probe(None, "missing", None)
    if deadline <= monotonic():
        return Probe(None, "timeout", None)
    if route.path is None:
        return Probe(None, "missing", None)
    identity = program_file_identity(route.path) if route.family == "agy" or mode == "service_start" else None
    child_env = _child_env(route, env)
    auth, auth_timed_out = None, False
    # A slow version command must leave time for the independent auth probe.
    active = (mode in {"cli_probe", "agy_refresh"} if route.family == "agy"
              else mode != "service_start" and not (mode == "dry_run" and route.family == "kimi"))
    if route.family == "grok":
        active = mode == "cli_probe"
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
        route.path, child_env, deadline, VERSION_SECONDS if mode == "service_start" else PROBE_SECONDS, cwd=cwd,
    )
    return Probe(version, result, auth, auth_timed_out, started_on_timeout=started, executable_identity=identity)


def service_program(route, probe, observed_at, *, source="service_start"):
    return {"path": route.path, "version": probe.version, "probe": probe.probe,
            "source": source, "observed_at": observed_at, "stale": probe.timed_out,
            "started_on_timeout": probe.started_on_timeout, "file_identity": probe.executable_identity}


def probe_replacement(route):
    """Use the version-only startup path. Discard a result spanning another replacement."""
    observed_at = utc_now()
    probe = probe_route(route, clean_child_env(), monotonic() + VERSION_SECONDS, mode="service_start")
    if probe.executable_identity != program_file_identity(route.path):
        return None
    return service_program(route, probe, observed_at, source="version_refresh")


def gather(routes, *, env=None, mode, cc_switch=False, state=None, cwd=None):
    env = clean_child_env(env)
    deadline = monotonic() + (VERSION_SECONDS if mode == "service_start" else PROBE_SECONDS)
    observed_at = utc_now()
    with ThreadPoolExecutor(max_workers=len(routes) + int(cc_switch)) as executor:
        programs = {family: executor.submit(probe_route, route, env, deadline, mode=mode, cwd=cwd,
                                           **({"state": state} if family == "agy" and state is not None else {}))
                    for family, route in routes.items()}
        cards = executor.submit(read_cards, timeout=PROBE_SECONDS - 0.5) if cc_switch else None
        return observed_at, {name: value.result() for name, value in programs.items()}, cards.result() if cards else None


def consent_snapshot(state, choice, *, extended=True):
    from .cc_switch import CONSENT_SCOPE_V1, CONSENT_SCOPE_V2

    if choice not in ("yes", "no"):
        with state.read() as db:
            settings = _modeb_inventory_settings(read_meta(db, "inventory", MODEB_INVENTORY_CONFIG))
            return settings["cc_switch_consent"] == "yes" and choice != "ask", settings["consent_at"]
    with state.write(notify=False) as tx:
        config = read_meta(tx._db, "inventory", MODEB_INVENTORY_CONFIG) or {}
        settings = _modeb_inventory_settings(config)
        changed = settings["cc_switch_consent"] != choice
        desired_scope = (CONSENT_SCOPE_V2 if extended else CONSENT_SCOPE_V1) if choice == "yes" else None
        scope_changed = settings.get("cc_switch_consent_scope") != desired_scope
        if changed or choice == "no":
            tx._db.execute("""
                UPDATE state_meta SET value=json_set(value,'$.settings.cc_switch',NULL)
                WHERE ns='inventory' AND k GLOB 'entry/*' AND json_extract(value,'$.settings.cc_switch') IS NOT NULL
            """)
        if changed or scope_changed or choice == "no" and (settings["cc_switch_versions"] or config.get("status")):
            now = utc_now()
            settings.update(cc_switch_consent=choice, cc_switch_versions=[])
            if desired_scope is not None:
                settings["cc_switch_consent_scope"] = desired_scope
            else:
                settings.pop("cc_switch_consent_scope", None)
            if changed or scope_changed:
                settings["consent_at"] = now
            tx.put_meta("inventory", MODEB_INVENTORY_CONFIG, {
                "v": 1, "observed_us": _modeb_us(now), "settings": settings,
            })
        return choice == "yes", settings["consent_at"]


def _sanitize_persisted_cards(family, raw_cards, *, salt):
    from .api_channels import channel_fingerprint

    sanitized = []
    for card in raw_cards:
        if not isinstance(card, dict):
            continue
        app = card.get("app_type")
        card_id = card.get("card_id")
        if not isinstance(app, str) or not isinstance(card_id, str) or type(card.get("db_is_current")) is not bool:
            continue
        fp = channel_fingerprint(salt, family, "cc_switch", f"{app}:{card_id}")
        sanitized.append({
            "app_type": app,
            "card_fp": fp,
            "card_short_id": fp[:10],
            "category": card.get("category") if isinstance(card.get("category"), str) else None,
            "db_is_current": card["db_is_current"],
        })
    return sanitized


def _prepare_cards(routes, result, observed_at, *, state_root_id=None):
    if result is None:
        return None
    salt = state_root_id or "default-salt"
    versions = version_observations(result)
    details = {key: result[key] for key in ("status", "reason", "before", "after") if key in result} | versions
    cards = {}
    for family, route in routes.items():
        app = CC_SWITCH_APP_TYPES.get(family)
        if result["status"] == "ok":
            raw_family = [card for card in result["cards"] if card["app_type"] == app]
            # Validate uniqueness against raw card_ids before redacting to salted fingerprints.
            raw_current = current_card_ids(raw_family)
            value = _sanitize_persisted_cards(family, raw_family, salt=salt)
            current = current_card_ids(value) if raw_current is not None else None
        else:
            value = "unknown"
            current = None
        cards[route.entry_id] = (dumps(observation(value, "cc_switch", observed_at)), current)
    return details, versions, cards


def _cards_invalidate_alias(prior, current, details):
    if not isinstance(prior, list):
        return False
    before = current_card_ids(prior)
    if details["status"] == "ok":
        return before is None or before != current
    return before is None or bool(before and details.get("reason") in (
        "incompatible_providers_columns", "incompatible_card_values", "conflicting_current_cards",
    ))


def record_probes(state, routes, programs, observed_at, *, source, cards=None, consent_version=None, timeout=None):
    salt = getattr(getattr(state, "generation", None), "state_root_id", None)
    prepared_cards = _prepare_cards(routes, cards, observed_at, state_root_id=salt) if source != "service_start" else None
    return _record_modeb_probes(state, routes, programs, observed_at, source, prepared_cards,
                                consent_version=consent_version, timeout=timeout)


def _record_modeb_cards(tx, entries, prepared, consent_version, observed_us):
    config = read_meta(tx._db, "inventory", MODEB_INVENTORY_CONFIG)
    settings = _modeb_inventory_settings(config)
    if config is None:
        tx.put_meta("inventory", MODEB_INVENTORY_CONFIG, {"v": 1, "observed_us": observed_us, "settings": settings})
    if (prepared is None or settings["cc_switch_consent"] != "yes" or settings["consent_at"] != consent_version
            or config is not None and observed_us < config.get("observed_us", 0)):
        return None
    details, versions, cards = prepared
    metadata = {"v": 1, "observed_us": observed_us, "status": details["status"],
                "settings": settings | {"cc_switch_versions": [versions] if versions else []}}
    if details.get("reason"):
        metadata["reason"] = details["reason"]
    tx.put_meta("inventory", MODEB_INVENTORY_CONFIG, metadata)
    for key, entry in entries.items():
        entry_settings = entry["settings"]
        prior = (entry_settings.get("cc_switch") or {}).get("value")
        encoded, current = cards[entry["entry_id"]]
        observed = _dict_json(encoded)
        if _cards_invalidate_alias(prior, current, details):
            _stale_modeb_alias(entry_settings, observed["observed_at"])
        entry_settings["cc_switch"] = observed
        tx.put_meta("inventory", key, entry)
    return details


def _stale_modeb_alias(settings, observed_at):
    alias = _modeb_user_field(settings, "alias")
    if not alias or alias["stale"] or (alias["confirmed_at"] or alias["observed_at"] or "") > observed_at:
        return False
    _set_modeb_user_field(settings, "alias", alias["value"], alias["observed_at"], stale=True)
    return True


def _record_modeb_probes(state, routes, programs, observed_at, source, cards, *, consent_version, timeout):
    from chancery.api.modeb_info import entry_key, program_key

    if not routes and source == "service_start":
        return
    observed_us = _modeb_us(observed_at)
    keys = {}
    for family, route in routes.items():
        if route.path is not None and (probe := programs.get(family)) is not None:
            key = program_key(route)
            if probe.executable_identity is None or key == "program/" + fingerprint(
                [route.entry_id, route.path, probe.executable_identity],
            ):
                keys[family] = key
    with state.write(notify=False, timeout=timeout) as tx:
        entries, probed = {}, {}
        for family, route in routes.items():
            key = entry_key(route)
            previous = read_meta(tx._db, "inventory", key) or {}
            settings = {"family": family, "home": route.home, "role": "caller_only" if family == "claude" else "callee",
                        "profile": route.profile, "alias": None, "note": None, "model_preferences": None,
                        "cc_switch": None, "user_fields": [], **previous.get("settings", {})}
            entry = {"v": 1, "provider": family, "entry_id": route.entry_id, "observed_us": observed_us,
                     "source": route.source, "settings": settings}
            if previous and (source == "service_start" or previous["observed_us"] > observed_us):
                entry = previous | {"settings": settings}
            elif source != "service_start" and programs.get(family) is not None:
                probed[family] = route.entry_id
            entries[key] = entry
            _record_modeb_program(tx, route, keys.get(family), programs.get(family), entry, source,
                                  observed_us, observed_at)
            tx.put_meta("inventory", key, entry)
        if source != "service_start":
            for family, current_id in probed.items():
                stale = []
                for key, alias, fields in tx._db.execute("""
                    SELECT k,json_extract(value,'$.settings.alias'),json_extract(value,'$.settings.user_fields')
                    FROM state_meta WHERE ns='inventory' AND k GLOB 'entry/*'
                      AND json_extract(value,'$.provider')=? AND json_extract(value,'$.entry_id')<>?
                      AND json_extract(value,'$.observed_us')<?
                      AND json_type(value,'$.settings.alias')='text'
                """, (family, current_id, observed_us)):
                    labels = {"alias": alias, "user_fields": load_json(fields) if fields else []}
                    if _stale_modeb_alias(labels, observed_at):
                        stale.append((dump_json(labels["user_fields"]), key))
                tx._db.executemany("""
                    UPDATE state_meta SET value=json_set(value,'$.settings.user_fields',json(?))
                    WHERE ns='inventory' AND k=?
                """, stale)
            return _record_modeb_cards(tx, entries, cards, consent_version, observed_us)


def _merge_version_probe(previous, probe, source, observed_us):
    details = previous.get("settings", {})
    concluded_us = previous.get("observed_us", 0) if previous.get("status") != "timeout" else 0
    attempted_us = details.get("version_attempt_us", previous.get("observed_us", 0))
    started_us = details.get("version_started_us", 0)
    status, version = previous.get("status", "timeout"), details.get("version")

    if probe.timed_out:
        if observed_us >= attempted_us:
            attempted_us = observed_us
            if previous.get("source") == "service_start" and source != "service_start" and probe.started_on_timeout:
                status, version, concluded_us = "timeout", None, 0
        if probe.started_on_timeout:
            started_us = max(started_us, observed_us)
    elif observed_us >= attempted_us or observed_us > concluded_us:
        status, version, concluded_us = probe.probe, probe.version, observed_us
        attempted_us = max(attempted_us, observed_us)

    return status, concluded_us or attempted_us, {
        "version": version, "version_attempt_us": attempted_us, "version_started_us": started_us,
    }


def _record_modeb_program(tx, route, key, probe, entry, source, observed_us, observed_at):
    if probe is None or key is None:
        return
    previous = read_meta(tx._db, "inventory", key) or {}
    if previous and source == "service_start" and previous["source"] != "service_start":
        return
    prior_settings = previous.get("settings", {})
    prior_auth = prior_settings.get("auth") or {}
    auth = prior_auth.copy()
    prior_auth_time = prior_auth.get("observed_at")
    auth_observed_us = _modeb_us(prior_auth_time) if prior_auth_time else 0
    auth_attempt_us = prior_settings.get("auth_attempt_us", auth_observed_us)
    if probe.auth_timed_out and observed_us >= auth_attempt_us:
        auth_attempt_us = observed_us
        auth["probe_timed_out"] = True
    elif probe.auth:
        stamp = probe.auth.get("observed_at") or observed_at
        stamp_us = _modeb_us(stamp)
        if stamp_us >= auth_observed_us:
            auth = {"source": "terminal", "observed_at": stamp, **{
                field: probe.auth[field] for field in ("status", "method", "native_status", "source")
                if field in probe.auth
            }}
            if stamp_us < auth_attempt_us:
                auth["probe_timed_out"] = True
            auth_attempt_us = max(auth_attempt_us, stamp_us)
            if prior_auth_time and any(prior_auth.get(field) != auth.get(field)
                                       for field in ("status", "method", "native_status")):
                _stale_modeb_alias(entry["settings"], stamp)
    if source != "service_start" and _modeb_user_field(entry["settings"], "alias") and not previous:
        # Executable replacement creates a new program key, even for the same path.
        if tx._db.execute("""
            SELECT 1 FROM state_meta WHERE ns='inventory' AND k GLOB 'program/*'
              AND json_extract(value,'$.entry_id')=? LIMIT 1
        """, (route.entry_id,)).fetchone():
            _stale_modeb_alias(entry["settings"], observed_at)
    status, version_us, details = _merge_version_probe(previous, probe, source, observed_us)
    tx.put_meta("inventory", key, {"v": 1, "provider": route.family, "entry_id": route.entry_id, "source": source,
                                  "status": status, "observed_us": version_us,
                                  "settings": {"path": route.path, "auth": auth, "auth_attempt_us": auth_attempt_us,
                                               **details}})
    if probe.probe in ("missing", "timeout") and not probe.started_on_timeout and not probe.auth:
        return
    invocation = uuid4().hex
    tx.insert_call_audit(AuditCall(invocation, source, "agent_program_probe",
                                  provider=None if route.family == "claude" else route.family,
                                  timing={"v": 1, "done_ns": observed_us * 1000}))
    failure = probe.probe != "ok" or bool(auth.get("status") in ("auth_required", "error"))
    tx.publish_call_audit(invocation, {"v": 1, "stage": "program_probe", "code": probe.probe},
                          classification="failure" if failure else None,
                          failure_ns=observed_us * 1000 if failure else None)


@contextmanager
def service_probe_storage(state, routes, programs, observed_at):
    """Persist connection probes without waiting for a writer on the startup path."""
    def record(timeout):
        record_probes(state, routes, programs, observed_at, source="service_start", timeout=timeout)

    def busy(exc):
        from chancery.state import write_busy

        return write_busy(exc) or isinstance(exc, ModeBError) and exc.code == "busy"

    try:
        record(0)
    except (OSError, sqlite3.Error, ModeBError) as exc:
        if not busy(exc):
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
                if not busy(exc):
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
    from chancery.agents.provider_bindings import clear_live_cache

    allowed, version = consent_snapshot(state, choice)
    if choice is not None:
        clear_live_cache()
    observed_at, programs, cards = gather(routes, env=env, mode=source, cc_switch=allowed, state=state)
    store_source = "cli_probe" if source == "agy_refresh" else source
    published = record_probes(state, routes, programs, observed_at, source=store_source,
                              cards=cards, consent_version=version)
    return programs, published
