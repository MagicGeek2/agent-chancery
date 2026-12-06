"""Read Codex's advertised menu without opening a native thread."""

from itertools import count
from pathlib import Path
from time import monotonic

from chancery import __version__
from chancery.common import is_utf8, utc_now
from chancery.native import NativeError
from chancery.native.codex.connection import AppServer, CodexError

from .catalog import ModelCombination, NativeObservation
from .routes import program_file_identity


QUOTA_READ_SECONDS = 1.5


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
        raise CodexError("native_catalog_rpc_error", "The native catalog request failed")
    raise CodexError("native_catalog_timeout", "Timed out waiting for the native catalog")


def _percent(value):
    return type(value) in (int, float) and 0 <= value <= 100


def _reset_time(value):
    # The wire schema uses Unix seconds. Arbitrary strings and overflows stay private.
    return value if type(value) is int and 0 < value <= 253402300799 else None


def _quota_window(value):
    if not isinstance(value, dict):
        return None, None
    remaining = value.get("remainingPercent")
    if not _percent(remaining):
        used = value.get("usedPercent")
        remaining = 100 - used if _percent(used) else None
    return remaining, _reset_time(value.get("resetsAt")) if remaining is not None else None


def _quota_hint(result):
    if not isinstance(result, dict):
        return None
    buckets = result.get("rateLimitsByLimitId")
    codex = buckets.get("codex") if isinstance(buckets, dict) else None
    for limits in (codex, result.get("rateLimits")):
        if not isinstance(limits, dict):
            continue
        primary, first_reset = _quota_window(limits.get("primary"))
        secondary, second_reset = _quota_window(limits.get("secondary"))
        remaining = [value for value in (primary, secondary) if value is not None]
        if remaining:
            resets = [value for value in (first_reset, second_reset) if value is not None]
            return {
                "source": "codex_rate_limits_read",
                "observed_at": utc_now(),
                "primary_remaining_percent": primary,
                "secondary_remaining_percent": secondary,
                "resets_at": min(resets, default=_reset_time(limits.get("resetsAt"))),
                "low_remaining": min(remaining) <= 15,
            }
    return None


def _read_quota(server, catalog_deadline):
    now = monotonic()
    deadline = min(catalog_deadline, now + QUOTA_READ_SECONDS)
    if now >= deadline:
        return None
    # This is the last write on a private connection. Bound pipe backpressure too.
    server.transport.write_timeout = deadline - now
    try:
        return _quota_hint(_request(server, 0, "account/rateLimits/read", None, deadline))
    except NativeError:
        return None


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


def read_codex_catalog(argv, workspace, env, *, read_quota=True):
    mode = "cli" if len(argv) > 1 and argv[1] == "app-server" else "standalone"
    program = (argv[0], mode, program_file_identity(argv[0]))
    server = AppServer(argv, workspace, env, write_timeout=2)
    deadline = monotonic() + 3
    try:
        server.transport.start()
        hello = _request(server, 1, "initialize", {
            "clientInfo": {"name": "agent-chancery-catalog", "version": __version__},
            "capabilities": {"experimentalApi": True, "optOutNotificationMethods": ["account/rateLimits/updated"]},
        }, deadline)
        if not isinstance(hello.get("userAgent"), str) or not hello["userAgent"]:
            raise CodexError("native_catalog_invalid", "Codex did not identify its app-server")
        if "codexHome" in hello and (not isinstance(hello["codexHome"], str)
                                     or Path(hello["codexHome"]).resolve() != Path(env["CODEX_HOME"])):
            raise CodexError("native_catalog_route_mismatch", "Codex did not acknowledge the configured home")
        server.write({"method": "initialized"})
        combinations, menus = _catalog_rows(server, deadline)
        quota = _read_quota(server, deadline) if read_quota else None
    except NativeError as exc:
        reason = exc.code if isinstance(exc, CodexError) else "native_catalog_connection_failed"
        return NativeObservation(utc_now(), catalog_source="model/list", catalog_reason=reason,
                                 catalog_status="unsupported" if reason == "native_model_list_method_not_found"
                                 else "unverified", program=program)
    finally:
        server.shutdown()
    return NativeObservation(utc_now(), combinations=combinations, complete_effort_menus=menus,
                             catalog_source="model/list", program=program, quota_hint=quota)
