"""Observe native programs and publish only whitelisted inventory facts."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, replace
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
from tempfile import NamedTemporaryFile, TemporaryDirectory
from time import monotonic, sleep
from threading import Condition, Event, Lock, Thread
from uuid import uuid4

from chancery import __version__
from chancery.common import dumps, fingerprint, utc_now
from chancery.native import NativeError, Transport, encode
from chancery.native.adapter import _choices, _option
from chancery.native.agy import combination_settings, is_authentication_required, supports_session_method
from chancery.native.env import clean_child_env
from chancery.native.process import process_group_absent, stop_probe_group
from chancery.state import _flock_try, _open_private, write_busy
from chancery.state.modeb_schema import read_meta
from chancery.state.modeb_store import AuditCall, ModeBError, ModeBState
from chancery.state.v025_extension import CC_SWITCH_VERSIONS_DDL, PROGRAM_LAUNCH_DDL
from chancery.state.write_batches import MAX_ROWS, WriteBudget, encoded_size

from . import mark_alias_stale, observation, put_entry, put_program, version_observed_at
from .cc_switch import VERSION_FIELDS, current_card_ids, read_cards, version_observations
from .quota import QuotaResult, parse_agy_quota, parse_kimi_quota
from .routes import path_failure, program_file_identity


PROBE_SECONDS = 20
VERSION_SECONDS = 2
AGY_AUTH_SECONDS = 15
AGY_AUTH_TTL_SECONDS = 30
AGY_MENU_TTL_SECONDS = 30
AGY_MENU_SECONDS = 10
AGY_QUOTA_SECONDS = 12.0
AGY_ADMISSION_MENU_SECONDS = 5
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
    deadline = min(quota_deadline, monotonic() + 4)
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


def probe_kimi_quota(route, *, env=None, timeout=10.0):
    timeout = min(timeout, 10.0)
    deadline = monotonic() + timeout
    io_deadline = deadline - min(1.0, timeout / 5)
    ready_deadline = min(io_deadline, monotonic() + 5)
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
        self.state = state
        self.modeb = isinstance(state, ModeBState)
        self.path = route.path
        self.identity = program_file_identity(route.path) if route.path is not None else None
        self.cwd = Path.cwd() if cwd is None else Path(cwd).resolve()
        self.env = clean_child_env(env)
        # Hash the relevant child configuration, leaving credentials and paths
        # out of the shared observations and lock names.
        context = {name: value for name, value in self.env.items()
                   if name.startswith(("GEMINI_", "GOOGLE_GEMINI_"))
                   or name.upper() in _AGY_CONTEXT_ENV}
        root_id = state.generation.state_root_id if self.modeb else state.state_root_id
        self.key = fingerprint([root_id, route.entry_id, self.path, self.identity, str(self.cwd), context])
        self.directory = state.root / "locks"

    def _path(self, kind, extension):
        return self.directory / f"agy-{kind}-{self.key}.{extension}"

    def read(self, kind):
        if self.identity is None:
            return {}
        if self.modeb:
            with self.state.read() as db:
                saved = read_meta(db, "inventory", f"probe/agy-{kind}-{self.key}")
            return saved["settings"] if saved else {}
        path = self._path(kind, "json")
        try:
            with os.fdopen(_open_private(path, os.O_RDONLY), "r", encoding="utf-8") as source:
                return _dict_json(source.read())
        except FileNotFoundError:
            return {}

    def _save(self, kind, observation, *, invocation=None, publish=True):
        if self.modeb:
            attempted = datetime.fromisoformat(observation["attempted_at"]).timestamp()
            ttl = AGY_AUTH_TTL_SECONDS if kind == "auth" else AGY_MENU_TTL_SECONDS
            with self.state.write(notify=False) as tx:
                tx.put_meta("inventory", f"probe/agy-{kind}-{self.key}", {
                    "v": 1, "provider": "agy", "status": observation["attempt"]["status"],
                    "observed_us": int(attempted * 1_000_000), "cooldown_us": int((attempted + ttl) * 1_000_000),
                    "settings": observation,
                })
                if invocation is not None:
                    self._audit_attempt(tx, invocation, observation["attempt"]["status"], publish)
            return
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

    @contextmanager
    def _lease(self, kind):
        if self.modeb:
            lease = self.state.leases.try_acquire("host", f"agy-probe:{kind}:{self.key}")
            try:
                yield lease is not None
            finally:
                if lease is not None:
                    lease.release()
            return
        fd = _open_private(self._path(kind, "lock"), os.O_RDWR | os.O_CREAT)
        try:
            yield _flock_try(fd)
        finally:
            os.close(fd)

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
            if program_file_identity(self.path) != self.identity or self.modeb and timeout <= 0:
                return {}
            invocation = None
            if before_probe is not None:
                before_probe()
            elif self.modeb:
                invocation = uuid4().hex
            # Publish the attempt before starting a child, so even a service
            # exit during the probe keeps the cooldown visible to other readers.
            initial = {**saved, "attempted_at": utc_now(), "attempt": {"status": "pending"}}
            self._save_attempt(kind, initial, invocation, publish=False)
            probe = probe_agy_auth if kind == "auth" else probe_agy_models
            result = {}
            try:
                try:
                    result = probe(self.path, env=self.env, cwd=self.cwd, timeout=timeout)
                finally:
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
            tx.insert_call_audit(AuditCall(invocation, "agy-probe", "agent_catalog_probe", provider="agy"))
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
        elif route.family == "agy":
            auth = probe_agy_auth(route.path, env=env, timeout=min(AGY_AUTH_SECONDS, deadline - monotonic()))
            return auth, auth["status"] == "timeout"
    except (subprocess.TimeoutExpired, TimeoutError):
        return None, True
    except (OSError, ValueError, http.client.HTTPException):
        pass
    return auth, False


def probe_route(route, env, deadline, *, mode, state=None, cwd=None):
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
        route.path, child_env, deadline, VERSION_SECONDS if mode == "service_start" else PROBE_SECONDS, cwd=cwd,
    )
    return Probe(version, result, auth, auth_timed_out, started_on_timeout=started, executable_identity=identity)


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
    if isinstance(state, ModeBState):
        return _record_modeb_probes(state, routes, programs, observed_at, source, timeout=timeout)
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


def _record_modeb_probes(state, routes, programs, observed_at, source, *, timeout=None):
    from chancery.api.modeb_info import entry_key, program_key

    if not routes:
        return
    observed_us = int(datetime.fromisoformat(observed_at).timestamp() * 1_000_000)
    with state.write(notify=False, timeout=timeout) as tx:
        for family, route in routes.items():
            key = entry_key(route)
            previous = read_meta(tx._db, "inventory", key)
            if previous is None:
                tx.put_meta("inventory", key, {"v": 1, "provider": family, "entry_id": route.entry_id,
                                              "observed_us": observed_us, "source": route.source})
            probe = programs.get(family)
            if probe is None or route.path is None:
                continue
            key = program_key(route)
            previous = read_meta(tx._db, "inventory", key)
            if previous is not None and previous["observed_us"] > observed_us:
                continue
            auth = ({key: value for key, value in probe.auth.items()
                     if key in ("status", "method", "native_status", "source")} if probe.auth else None)
            if auth:
                auth.update(observed_at=observed_at, probe_timed_out=probe.auth_timed_out)
            tx.put_meta("inventory", key, {"v": 1, "provider": family, "entry_id": route.entry_id, "source": source,
                                          "status": probe.probe, "observed_us": observed_us,
                                          "settings": {"version": probe.version, "auth": auth}})
            if probe.probe in ("missing", "timeout") and not probe.started_on_timeout and not auth:
                continue
            invocation = uuid4().hex
            tx.insert_call_audit(AuditCall(invocation, source, "agent_program_probe",
                                          provider=None if family == "claude" else family,
                                          timing={"v": 1, "done_ns": observed_us * 1000}))
            failure = probe.probe != "ok" or probe.timed_out or bool(auth and auth.get("status") in ("auth_required", "error"))
            tx.publish_call_audit(invocation, {"v": 1, "stage": "program_probe", "code": probe.probe},
                                  classification="failure" if failure else None)


@contextmanager
def service_probe_storage(state, routes, programs, observed_at):
    """Persist connection probes without waiting for a writer on the startup path."""
    def record(timeout):
        record_probes(state, routes, programs, observed_at, source="service_start", timeout=timeout)

    def busy(exc):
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
    allowed, version = consent_snapshot(state, choice)
    observed_at, programs, cards = gather(routes, env=env, mode=source, cc_switch=allowed, state=state)
    store_source = "cli_probe" if source == "agy_refresh" else source
    published = record_probes(state, routes, programs, observed_at, source=store_source,
                              cards=cards, consent_version=version)
    return programs, published
