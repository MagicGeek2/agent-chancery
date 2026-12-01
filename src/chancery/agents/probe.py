"""Observe native programs and publish only whitelisted inventory facts."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, replace
import errno
import http.client
import json
import logging
import os
import re
import select
import socket
import sqlite3
import subprocess
from time import monotonic
from threading import Event, Lock, Thread

from chancery.common import dumps, utc_now
from chancery.state import write_busy
from chancery.state.v025_extension import CC_SWITCH_VERSIONS_DDL, PROGRAM_LAUNCH_DDL
from chancery.state.write_batches import MAX_ROWS, WriteBudget, encoded_size

from . import mark_alias_stale, observation, put_entry, put_program, version_observed_at
from .cc_switch import VERSION_FIELDS, current_card_ids, read_cards, version_observations
from .routes import CODEX_APP_SERVER_SOURCE, path_failure, program_file_identity, resolve_codex_app_server


PROBE_SECONDS = 20
VERSION_SECONDS = 2
_APP_SERVER_VERSION_LOCK = Lock()
EXEC_ERRORS = {getattr(errno, name) for name in (
    "EACCES", "EPERM", "ENOENT", "ENOTDIR", "ENOEXEC", "ELOOP", "ETXTBSY",
    "EBADEXEC", "EBADARCH", "ESHLIBVERS", "EBADMACHO",
) if hasattr(errno, name)}
VERSION_LINE = re.compile(
    r"(?:(?:codex(?:-cli|-app-server)?|dsh|DeepSeek Harness|claude|Claude Code|kimi|Kimi(?: Code)?(?: CLI)?)"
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

    @property
    def timed_out(self):
        return self.probe == "timeout"


def _dict_json(raw):
    try:
        result = json.loads(raw)
    except (ValueError, UnicodeError):
        return {}
    return result if isinstance(result, dict) else {}


def _child_env(route, env):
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
    env = os.environ if env is None else env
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
    except (subprocess.TimeoutExpired, TimeoutError):
        return None, True
    except (OSError, ValueError, http.client.HTTPException):
        pass
    return auth, False


def probe_route(route, env, deadline, *, mode):
    if deadline <= monotonic():
        return Probe(None, "timeout", None)
    if route.path is None:
        return Probe(None, "missing", None)
    child_env = _child_env(route, env)
    auth, auth_timed_out = None, False
    # A slow version command must leave time for the independent auth probe.
    if (mode != "service_start" and not (mode == "dry_run" and route.family == "kimi")
            and path_failure(route.path) is None):
        auth, auth_timed_out = _probe_auth(route, child_env, deadline)
    version, result, started = _version(
        route.path, child_env, deadline, VERSION_SECONDS if mode == "service_start" else PROBE_SECONDS,
    )
    return Probe(version, result, auth, auth_timed_out, started_on_timeout=started)


def gather(routes, *, env=None, mode, cc_switch=False):
    env = os.environ.copy() if env is None else env
    deadline = monotonic() + (VERSION_SECONDS if mode == "service_start" else PROBE_SECONDS)
    observed_at = utc_now()
    with ThreadPoolExecutor(max_workers=len(routes) + int(cc_switch)) as executor:
        programs = {family: executor.submit(probe_route, route, env, deadline, mode=mode)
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
    _record_version(db, route, probe, source, observed_at, before)
    last_attempt = (before["auth_attempt_at"] or "") if before is not None else ""
    if probe.auth_timed_out:
        if observed_at >= last_attempt:
            db.execute("UPDATE v025_program_observation SET auth_stale=1,auth_attempt_at=? "
                       "WHERE entry_id=? AND path=?", (observed_at, route.entry_id, route.path))
    elif probe.auth is not None:
        prior = _dict_json(before["auth_json"]) if before is not None and before["auth_json"] else {}
        if observed_at < (prior.get("observed_at") or ""):
            return
        if prior and any(prior.get(key) != probe.auth.get(key) for key in ("status", "method", "native_status")):
            mark_alias_stale(db, route.entry_id)
        auth = {**probe.auth, "source": "terminal", "observed_at": observed_at, "path": route.path, "home": route.home}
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
            put_entry(db, route, observed_at, observed_program=True)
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
            _record_program(db, route, programs[family], source, observed_at)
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
    observed_at, programs, cards = gather(routes, env=env, mode=source, cc_switch=allowed)
    published = record_probes(state, routes, programs, observed_at, source=source, cards=cards, consent_version=version)
    return programs, published
