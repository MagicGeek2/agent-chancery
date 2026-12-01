"""Prepare a policy candidate that preserves each old registration's scope."""

from hashlib import sha256
import tomllib

import tomlkit
from tomlkit.exceptions import TOMLKitError

from chancery.features import agy_enabled

from .project import ProjectError, legacy_permission_sets


INITIAL_DEFAULTS = {"codex": "native/native", "kimi": "yolo", "dsh": "auto-approve", "agy": "native"}


def route_id(client, scope, path, name):
    identity = "\0".join((client, scope, str(path), name)).encode()
    return f"{client}-{scope}-{sha256(identity).hexdigest()[:24]}"


def _policy_document(contents):
    try:
        document = tomlkit.parse(contents or b"schema = 1\n")
    except (TOMLKitError, UnicodeError) as exc:
        raise ProjectError("The policy file is not valid TOML") from exc
    schema = document.unwrap().get("schema")
    if type(schema) is not int or schema != 1:
        raise ProjectError("Use a schema = 1 policy file")
    if document.keys() - {"schema", "permissions", "routes", "defaults", "delegation", "notifications"}:
        raise ProjectError("The policy file contains unknown top-level fields")
    for key in ("permissions", "routes"):
        if key in document and not isinstance(document[key], dict):
            raise ProjectError(f"Expected a policy table for {key}")
    return document


def _allowed(settings, default, *, implicit=None):
    allowed = settings.get("allowed", [default if implicit is None else implicit])
    if not isinstance(allowed, list) or not all(isinstance(value, str) for value in allowed) or default not in allowed:
        raise ProjectError("The policy permission default must be one of its allowed values")
    return allowed


def route_permissions(policy, identifier, entry):
    """Compare an actual old argv with the runtime policy for the same route."""
    legacy = legacy_permission_sets(entry)
    rows = []
    for provider, before in legacy["effective"].items():
        approved = policy.permissions[provider]
        route = policy.routes.get(identifier, {}).get(provider)
        after = sorted(set(route.allowed) & set(approved.allowed)) if route else []
        default = approved.default if approved.default in after else route.default if route else None
        rows.append({
            "route_id": identifier, "provider": provider, "declared": list(legacy["declared"][provider]),
            "before": list(before), "after": after, "added": sorted(set(after) - set(before)),
            "removed": sorted(set(before) - set(after)), "old_default": before[0],
            "imported_default": route.default if route else None, "policy_default": approved.default,
            "resolved_default": default, "default_source": (
                "policy_default" if approved.default in after else "route_default" if default in after else None
            ),
            "equal": route is not None and route.default == before[0] and set(after) == set(before),
        })
    return rows


def legacy_report(policy, registrations):
    """Read allowed values from the effective policy for the saved routes."""
    rows = []
    for identifier, entry in registrations.items():
        for row in route_permissions(policy, identifier, entry):
            route = f"{identifier}/{row['provider']}"
            if row["imported_default"] is None:
                raise ProjectError(f"Missing imported permissions for {route}")
            if row["imported_default"] != row["old_default"]:
                raise ProjectError(f"The imported route default changed for {route}")
            rows.append(row)
    return rows


def policy_approves(contents, provider, values):
    settings = _policy_document(contents).get("permissions", {}).get(provider, {})
    if not isinstance(settings, dict):
        raise ProjectError(f"Invalid policy permissions for {provider}")
    default = INITIAL_DEFAULTS[provider]
    return set(values) <= set(_allowed(settings, settings.get("default", default), implicit=default))


def policy_routes(contents):
    return _policy_document(contents).get("routes", {})


def policy_import(contents, registrations, *, codex_allowed=(), new_bindings=()):
    """Return candidate TOML, its readback report, and any filtering diagnostics."""
    from chancery.policy.config import filter_agy_entries, parse_policy

    document = _policy_document(contents)
    include_agy = agy_enabled()
    diagnostics = ()
    if not include_agy:
        values = document.unwrap()
        diagnostics = filter_agy_entries(values)
        if diagnostics:
            document = tomlkit.parse(tomlkit.dumps(values))
    permissions = document.setdefault("permissions", tomlkit.table())
    routes = document.setdefault("routes", tomlkit.table())
    if codex_allowed:
        codex = permissions.setdefault("codex", tomlkit.table())
        if not isinstance(codex, dict):
            raise ProjectError("Invalid policy permissions for codex")
        default = codex.setdefault("default", INITIAL_DEFAULTS["codex"])
        codex["allowed"] = list(dict.fromkeys((*_allowed(codex, default), *codex_allowed)))
    for identifier, entry in registrations.items():
        declared = legacy_permission_sets(entry)
        if identifier in routes:
            # An explicit prior decision about this route is checked below.
            continue
        route_permissions = {}
        for provider, effective in declared["effective"].items():
            settings = permissions.setdefault(provider, tomlkit.table())
            if not isinstance(settings, dict):
                raise ProjectError(f"Invalid policy permissions for {provider}")
            default = settings.setdefault("default", INITIAL_DEFAULTS[provider])
            allowed = _allowed(settings, default)
            settings["allowed"] = list(dict.fromkeys((*allowed, *effective)))
            allowed_route = list(effective)
            if provider == "codex":
                allowed_route = ["native/native", *declared["declared"][provider]]
            route_permissions[provider] = {"allowed": allowed_route, "default": effective[0]}
        routes[identifier] = {"permissions": route_permissions}
    for identifier in new_bindings:
        routes.setdefault(identifier, {"permissions": {}})

    updated = document.as_string().encode()
    tomllib.loads(updated.decode())
    policy = parse_policy(updated, include_agy=include_agy)
    return updated, legacy_report(policy, registrations), diagnostics
