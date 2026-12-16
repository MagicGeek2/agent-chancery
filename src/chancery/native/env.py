"""Build an external process environment without carrying over host sessions."""

from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
import re
import tempfile
from typing import TYPE_CHECKING
from urllib.parse import urlsplit


if TYPE_CHECKING:
    from chancery.tasks.delegation_contract import DelegationGrant


_HOST_PREFIXES = ("CLAUDE", "ANTHROPIC", "ANTIGRAVITY_", "AGY_CLI_")
CALLEE_SUBPROCESS = "CHANCERY_CALLEE_SUBPROCESS"
_CALLEE_TEMP_PREFIX = "chancery-codex-callee-"
DELEGATION_DEPTH = "CHANCERY_DELEGATION_DEPTH"
PARENT_TASK_ID = "CHANCERY_PARENT_TASK_ID"
NESTED_DELEGATION = "CHANCERY_NESTED_DELEGATION"
DELEGATION_GRANT = "CHANCERY_DELEGATION_GRANT"
_LINEAGE_KEYS = {DELEGATION_DEPTH, PARENT_TASK_ID, NESTED_DELEGATION, DELEGATION_GRANT}
_HOST_KEYS = _LINEAGE_KEYS | {CALLEE_SUBPROCESS, "KIMI_CODE_SESSION_ID", "DSH_SESSION_ID", "CODEX_THREAD_ID"}
_CA_KEYS = ("SSL_CERT_FILE", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS")
_PROXY_KEYS = ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy")
_SERVICE_ENV: dict[str, str] | None = None
_LOG = logging.getLogger(__name__)


def _callee_temp_path(environ):
    path = Path(environ.get("TMPDIR") or "/tmp")
    return path if path.is_absolute() and path.name.startswith(_CALLEE_TEMP_PREFIX) else None


def callee_temp_directory(environ):
    """Give Codex a private TMPDIR before launch so standard env filtering preserves its role."""
    root = os.path.abspath(environ.get("TMPDIR") or "/tmp")
    directory = tempfile.TemporaryDirectory(prefix=_CALLEE_TEMP_PREFIX, dir=root, ignore_cleanup_errors=True)
    # Codex may pass only standard variables to MCP. Carry the same bounded
    # lineage through its private TMPDIR, never the rest of the environment.
    if PARENT_TASK_ID in environ:
        try:
            (Path(directory.name) / "lineage.json").write_text(json.dumps(
                {key: environ[key] for key in _LINEAGE_KEYS if key in environ}))
        except OSError:
            directory.cleanup()
            raise
    return directory


def is_callee_subprocess():
    # The inherited path carries the role even if the owner has already cleaned up the directory.
    return os.environ.get(CALLEE_SUBPROCESS) == "1" or _callee_temp_path(os.environ) is not None


@dataclass(frozen=True)
class DelegationContext:
    depth: int = 0
    parent_task_id: str | None = None
    nested_delegation: str = "allow"
    grant: "DelegationGrant | None" = None

    @classmethod
    def from_environment(cls):
        if not is_callee_subprocess() and not _LINEAGE_KEYS.intersection(os.environ):
            return cls()
        # A host can filter nonstandard variables. Never turn an incomplete
        # callee marker (including the Codex temporary directory) into a root.
        source = os.environ
        if (path := _callee_temp_path(source)) and not _LINEAGE_KEYS.intersection(source):
            try:
                source = json.loads((path / "lineage.json").read_text())
            except (OSError, ValueError, RecursionError):
                return cls(1, None, "deny")
            if not isinstance(source, dict) or not all(isinstance(v, str) for v in source.values()):
                return cls(1, None, "deny")
        depth = source.get(DELEGATION_DEPTH)
        parent = source.get(PARENT_TASK_ID, "")
        permission = source.get(NESTED_DELEGATION)
        if depth not in ("1", "2", "3") or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", parent):
            return cls(1, None, "deny")
        grant = None
        if DELEGATION_GRANT in source:
            from chancery.tasks.delegation_contract import DelegationGrant

            try:
                grant = DelegationGrant.from_dict(json.loads(source[DELEGATION_GRANT]))
            except (TypeError, ValueError, RecursionError):
                return cls(int(depth), parent, "deny")
            if grant.depth != int(depth):
                return cls(int(depth), parent, "deny")
            if grant.re_delegate != "allow" or grant.depth >= grant.max_depth:
                permission = "deny"
        return cls(int(depth), parent, "allow" if permission == "allow" else "deny", grant)

    def child(self, *, same_family, max_depth, requested=None, previous=None):
        previous = previous or {}
        if self.grant:
            max_depth = min(max_depth, self.grant.max_depth)
        depth = max(self.depth + 1, previous.get("delegation_depth", 0))
        if same_family and requested is None and previous.get("same_family"):
            requested = previous.get("nested_delegation")
        allow = (self.nested_delegation == "allow" and depth < max_depth
                 and previous.get("nested_delegation") != "deny"
                 and (requested == "allow" or requested is None and not same_family))
        return {"parent_task_id": self.parent_task_id, "delegation_depth": depth,
                "same_family": same_family, "nested_delegation": "allow" if allow else "deny"}


def worker_environment(task_id, delegation, env=None):
    """Start with the cleaned native environment and issue one worker's own markers."""
    child = clean_child_env(env)
    child[CALLEE_SUBPROCESS] = "1"
    if task_id is not None:
        # Pre-upgrade tasks can be resumed but never silently gain a new hop.
        child.update({PARENT_TASK_ID: task_id, DELEGATION_DEPTH: str(delegation.get("delegation_depth", 1)),
                      NESTED_DELEGATION: delegation.get("nested_delegation", "deny")})
        if grant := delegation.get("grant"):
            child[DELEGATION_GRANT] = json.dumps(grant, sort_keys=True, separators=(",", ":"))
    return child


def _proxy_certificate(value: str, temporary_roots: tuple[Path, ...]) -> bool:
    if not value:
        return False
    try:
        path = Path(value).resolve()
    except (OSError, RuntimeError, ValueError):
        return False
    names = (path.name.casefold(), Path(value).name.casefold())
    if not any(name.startswith("proxy_cert_") and name.endswith(".pem") for name in names):
        return False
    parts = tuple(part.casefold() for part in path.parts)
    return any(parts[:len(root.parts)] == tuple(part.casefold() for part in root.parts)
               for root in temporary_roots)


def _temporary_roots() -> tuple[Path, ...]:
    # Resolve aliases (including macOS /var and /tmp) even after the host
    # has removed the certificate. A same-name CA in a stable path is unrelated.
    return tuple(Path(root).resolve() for root in (
        tempfile.gettempdir(), "/var/folders", "/private/var/folders", "/tmp", "/private/tmp", "/var/tmp",
    ))


def _proxy_endpoint(value: str) -> tuple[str, int] | None:
    try:
        uri = urlsplit(value)
        port = uri.port
        # The observed injection is a bare HTTP proxy on loopback.
        if (uri.scheme == "http" and uri.hostname in {"127.0.0.1", "localhost", "::1"} and port
                and uri.username is None and uri.path in ("", "/") and not uri.query and not uri.fragment):
            return uri.hostname, port
    except ValueError:
        pass
    return None


def _removals(environ: Mapping[str, str]):
    host = {key for key in environ if key in _HOST_KEYS or key.startswith(_HOST_PREFIXES)}
    roots = _temporary_roots() if any(environ.get(key) for key in _CA_KEYS) else ()
    certs = {key for key in _CA_KEYS if _proxy_certificate(environ.get(key, ""), roots)}
    if not certs:
        return host, certs, set(), False

    endpoints = {key: endpoint for key in _PROXY_KEYS if (endpoint := _proxy_endpoint(environ.get(key, "")))}
    # Matching spellings of the same proxy variable provide stronger
    # pairing evidence than two different variables pointing to loopback.
    paired = {endpoints[key] for key in ("HTTP_PROXY", "HTTPS_PROXY")
              if key in endpoints and endpoints[key] == endpoints.get(key.lower())}
    if (not paired and any(key.startswith(("ANTIGRAVITY_", "AGY_CLI_")) for key in host)
            and all(key in endpoints for key in _PROXY_KEYS if environ.get(key))):
        paired = set(endpoints.values())
    if len(paired) != 1:
        return host, certs, set(), bool(endpoints)
    endpoint, = paired
    return host, certs, {key for key, value in endpoints.items() if value == endpoint}, False


def clean_child_env(environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Copy an explicit environment, or use the startup snapshot in a service."""
    if environ is None:
        if _SERVICE_ENV is not None:
            return _SERVICE_ENV.copy()
        environ = os.environ.copy()
    host, certs, proxies, ambiguous = _removals(environ)
    if ambiguous:
        _LOG.warning(
            "Retained proxy variables because the transient CA could not be paired with one loopback proxy. "
            "Removed %d host variables and %d certificate variables.", len(host), len(certs),
        )
    removed = host | certs | proxies
    child = {key: value for key, value in environ.items() if key not in removed}
    if (path := _callee_temp_path(environ)) is not None:
        child["TMPDIR"] = str(path.parent)
    return child


def describe_env_sanitization(environ: Mapping[str, str]) -> dict:
    """Report only category counts and whether the proxy association is ambiguous."""
    host, certs, proxies, ambiguous = _removals(environ)
    return {"host_variables_removed": len(host), "certificate_variables_removed": len(certs),
            "proxy_variables_removed": len(proxies), "proxy_association_ambiguous": ambiguous}


@contextmanager
def service_child_environment():
    """Freeze the child environment before probes and worker threads start."""
    global _SERVICE_ENV
    previous = _SERVICE_ENV
    _SERVICE_ENV = clean_child_env(os.environ.copy())
    try:
        yield
    finally:
        _SERVICE_ENV = previous
