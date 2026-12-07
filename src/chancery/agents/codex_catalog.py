"""Read Codex's advertised menu and quota without opening a native thread."""

from dataclasses import replace
from itertools import count
from pathlib import Path
from time import monotonic

from chancery import __version__
from chancery.common import is_utf8, utc_now
from chancery.native import NativeError
from chancery.native.codex.connection import AppServer, CodexError, app_server_argv, child_environment

from .catalog import ModelCombination, NativeObservation
from .quota import QuotaResult, codex_quota_hint, parse_codex_quota
from .routes import path_failure, program_file_identity


QUOTA_READ_SECONDS = 1.5
QUOTA_METHOD = "account/rateLimits/read"


def _request(server, ident, method, params, deadline):
    frame = {"id": ident, "method": method}
    if params is not None:
        frame["params"] = params
    server.write(frame)
    while (remaining := deadline - monotonic()) > 0:
        packet = server.receive(remaining)
        if packet is None:
            break
        if packet.eof or packet.overflow:
            raise CodexError("native_catalog_connection_lost", "Codex catalog stream interrupted")
        server.finish_receive(packet.receive_seq)
        message = packet.message
        if not isinstance(message, dict) or "method" in message or type(message.get("id")) is not int or message["id"] != ident:
            continue
        if "error" not in message and isinstance(result := message.get("result"), dict):
            return result
        error = message.get("error")
        if method == "model/list" and isinstance(error, dict) and error.get("code") == -32601:
            raise CodexError("native_model_list_method_not_found", "The app-server does not implement model/list")
        if method == QUOTA_METHOD and isinstance(error, dict) and type(code := error.get("code")) is int:
            if code == -32601:
                raise CodexError("method_unsupported", "The app-server does not implement the quota method")
            if code in (401, 403):
                raise CodexError("auth_required", "The app-server refused account access")
        raise CodexError("native_catalog_rpc_error", "The native catalog request failed")
    raise CodexError("native_catalog_timeout", "Timed out waiting for the native catalog")


def _quota_hint(result):
    return codex_quota_hint(parse_codex_quota(result, utc_now()))


def _read_quota(server, catalog_deadline, *, detailed=False):
    now = monotonic()
    deadline = min(catalog_deadline, now + QUOTA_READ_SECONDS)
    if now >= deadline:
        result = QuotaResult(reason="timeout", probed=False)
    else:
        # This is the last write on a private connection. Bound pipe backpressure too.
        server.transport.write_timeout = deadline - now
        result = _quota_rpc(server, 0, deadline)
    return result if detailed else codex_quota_hint(result.snapshot)


def _quota_failure(error, deadline):
    return {
        "method_unsupported": "method_unsupported", "auth_required": "auth_required",
        "native_catalog_timeout": "timeout", "native_catalog_invalid": "invalid_response",
        "native_catalog_route_mismatch": "route_mismatch", "local_executable_lookup": "program_unavailable",
    }.get(error.origin, "timeout" if monotonic() >= deadline else "transport_error")


def _quota_rpc(server, ident, deadline):
    try:
        snapshot = parse_codex_quota(_request(server, ident, QUOTA_METHOD, None, deadline), utc_now())
    except NativeError as error:
        return QuotaResult(reason=_quota_failure(error, deadline))
    return QuotaResult(snapshot) if snapshot is not None else QuotaResult(reason="invalid_response")


def _initialize(server, env, deadline, *, client="agent-chancery-catalog", bounded=False):
    if bounded:
        _bound_write(server, deadline)
    hello = _request(server, 1, "initialize", {
        "clientInfo": {"name": client, "version": __version__},
        "capabilities": {"experimentalApi": True, "optOutNotificationMethods": ["account/rateLimits/updated"]},
    }, deadline)
    if not isinstance(hello.get("userAgent"), str) or not hello["userAgent"]:
        raise CodexError("native_catalog_invalid", "Codex did not identify its app-server")
    if "codexHome" in hello and (not isinstance(hello["codexHome"], str)
                                 or Path(hello["codexHome"]).resolve() != Path(env["CODEX_HOME"])):
        raise CodexError("native_catalog_route_mismatch", "Codex did not acknowledge the configured home")
    if bounded:
        _bound_write(server, deadline)
    server.write({"method": "initialized"})


def _bound_write(server, deadline):
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise CodexError("native_catalog_timeout", "The app-server request deadline elapsed")
    server.transport.write_timeout = remaining


def _probe_quota(argv, workspace, env, deadline):
    program = argv[0], program_file_identity(argv[0])
    reserve = min(1.0, max(0.0, (deadline - monotonic()) / 2))
    io_deadline = deadline - reserve
    hello_deadline = min(io_deadline, monotonic() + 3)
    server = AppServer(argv, workspace, env, write_timeout=0, retain_stderr=False)
    try:
        _bound_write(server, hello_deadline)
        server.transport.start()
        _initialize(server, env, hello_deadline, client="agent-chancery-quota", bounded=True)
        quota_deadline = min(io_deadline, monotonic() + 5)
        _bound_write(server, quota_deadline)
        result = _quota_rpc(server, 2, quota_deadline)
    except NativeError as error:
        result = QuotaResult(reason=_quota_failure(error, hello_deadline), probed=server.transport.pid is not None)
    except (OSError, ValueError, RuntimeError):
        result = QuotaResult(reason="transport_error", probed=server.transport.pid is not None)
    finally:
        try:
            cleanup = server.shutdown(timeout=max(0, deadline - monotonic()), disposable_probe=True)
        except (OSError, ValueError, RuntimeError):
            cleanup = {}
    if not cleanup.get("resources_released"):
        return QuotaResult(reason="cleanup_failed", probed=result.probed, program=program)
    return replace(result, program=program)


def read_codex_quota(route, *, env=None, cwd=None, timeout=10.0, deadline=None):
    """Read the account limit RPC on a private connection without opening a turn."""
    limit = monotonic() + min(timeout, 10.0)
    deadline = min(deadline, limit) if deadline is not None else limit
    if route.path is None:
        return QuotaResult(reason="program_unavailable", probed=False)
    workspace = str(Path(cwd or Path.cwd()).absolute())
    environment = child_environment(route.home, env=env)
    argv = app_server_argv(route.path, env=environment, cwd=workspace)
    if not Path(argv[0]).is_absolute() or path_failure(argv[0]) is not None:
        return QuotaResult(reason="program_unavailable", probed=False)
    if monotonic() >= deadline:
        return QuotaResult(reason="timeout", probed=False)
    return _probe_quota(argv, workspace, environment, deadline)


def _catalog_rows(server, deadline):
    combinations = {}
    known_menus = set()
    cursors = set()
    params = {"limit": 100}
    for ident in count(2):
        page = _request(server, ident, "model/list", params, deadline)
        if not isinstance(data := page.get("data"), list):
            raise CodexError("native_catalog_invalid", "The model catalog has no data array")
        for row in data:
            if not isinstance(row, dict) or row.get("hidden") is True:
                continue
            model = row.get("model")
            if not isinstance(model, str) or not model or not is_utf8(model):
                continue
            choices = row.get("supportedReasoningEfforts")
            efforts = [] if not isinstance(choices, list) else [item.get("reasoningEffort") for item in choices
                                                               if isinstance(item, dict)]
            efforts = [effort for effort in efforts if isinstance(effort, str) and effort and is_utf8(effort)]
            if isinstance(choices, list) and len(efforts) == len(choices):
                known_menus.add(model)
            for effort in efforts or (None,):
                combinations[model, effort] = ModelCombination(model, effort)
        cursor = page.get("nextCursor")
        if cursor is None:
            return tuple(combinations.values()), frozenset(known_menus)
        if not isinstance(cursor, str) or not cursor or cursor in cursors:
            raise CodexError("native_catalog_invalid", "The model catalog cursor did not advance")
        cursors.add(cursor)
        params["cursor"] = cursor


def read_codex_catalog(argv, workspace, env, *, read_quota=True, quota_probe=None):
    program = argv[0], "cli", program_file_identity(argv[0])
    server = AppServer(argv, workspace, env, write_timeout=2, retain_stderr=False)
    deadline = monotonic() + 3
    try:
        server.transport.start()
        _initialize(server, env, deadline)
        combinations, menus = _catalog_rows(server, deadline)
        if not read_quota:
            quota = None
        elif quota_probe is None:
            quota = _read_quota(server, deadline, detailed=True)
        else:
            quota = quota_probe(lambda: replace(_read_quota(server, deadline, detailed=True),
                                                program=(program[0], program[2])), deadline)
    except NativeError as exc:
        reason = exc.code if isinstance(exc, CodexError) else "native_catalog_connection_failed"
        return NativeObservation(utc_now(), catalog_source="model/list", catalog_reason=reason,
                                 catalog_status="unsupported" if reason == "native_model_list_method_not_found"
                                 else "unverified", program=program)
    finally:
        server.shutdown()
    snapshot = quota.snapshot if quota is not None else None
    return NativeObservation(utc_now(), combinations=combinations, complete_effort_menus=menus,
                             catalog_source="model/list", program=program, quota_hint=codex_quota_hint(snapshot),
                             quota_snapshot=snapshot, quota_reason=quota.reason if quota is not None else None)
