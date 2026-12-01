"""Compare configured routes with the approved cut and check the saved rebind."""

from pathlib import Path
import os
import shlex

from chancery.policy.config import parse_policy
from chancery.policy.selection import allowed_permissions
from chancery.release import observe_registrations, stable_entry

from .installation import (PROJECT_HOOK_FILES, _options, _scan_hook_file, _template_reason, hook_definition,
                           hook_templates, managed_skill, user_hook_files)
from .migration import route_id, route_permissions
from .project import ProjectError, SERVER_NAME, legacy_permission_sets, serve_binding, serve_settings


HOOK_FLAGS = {"claude": "claude_hook_wake", "codex": "codex_desktop_notify"}


def _key(row):
    return row["client"], row["scope"], row["location"]


def registration_plan(observed, roots, *, policy=None, earlier=None):
    registrations, routes = [], []
    previous = {_key(item): item for item in (earlier or {}).get("registrations", [])}
    for row, entry in observed:
        disposition = "independent"
        if row["status"] == "unverified" or row["status"] == "observed" and row["state_dir"] is None:
            disposition = "needs_review"
        elif row["status"] == "observed" and row["state_dir"] in roots:
            disposition = "rebind"
        elif row["status"] == "observed" and row.get("launch") in {"stable", "current_direct"}:
            disposition = "pointer_only"
        item = {**row, "disposition": disposition}
        if disposition == "rebind":
            try:
                options = serve_settings(entry)
                client, scope, location = _key(row)
                if options.get("caller_family", client) != client:
                    raise ProjectError("Configured caller does not match this registration")
                if policy is not None:
                    identifier = options.get("route_id") or route_id(client, scope, location, SERVER_NAME)
                    item["route_id"] = identifier
                    routes.extend(route_permissions(policy, identifier, entry))
                elif "route_id" not in options:
                    item["legacy_permissions"] = _legacy_permissions(entry)
                else:
                    old = previous.get(_key(row), {})
                    if "legacy_permissions" in old:
                        item["legacy_permissions"] = old["legacy_permissions"]
                    else:
                        old_routes = [route for route in (earlier or {}).get("routes", [])
                                      if route["route_id"] == old.get("route_id")]
                        if old_routes:
                            item["legacy_permissions"] = {route["provider"]: sorted(route["before"]) for route in old_routes}
            except ProjectError:
                item["disposition"] = "needs_review"
        registrations.append(item)
    return registrations, routes


def _legacy_permissions(entry):
    return {provider: sorted(values) for provider, values in legacy_permission_sets(entry)["effective"].items()}


def _permission_matches(entry, reference, routes, policy):
    if policy is None:
        return ("legacy_permissions" not in reference
                or _legacy_permissions(entry) == reference["legacy_permissions"])
    binding = serve_binding(entry)
    for route in routes:
        if route["route_id"] != binding.route_id:
            continue
        provider = route["provider"]
        allowed, fallback = allowed_permissions(policy, provider, binding)
        global_default = policy.permissions[provider].default
        default = global_default if global_default in allowed else fallback
        if sorted(allowed) != route["after"] or default != route["resolved_default"]:
            return False
    return True


def _user_config_dir(row):
    folder = Path(row["location"]).parent
    if row["client"] == "claude" and folder == Path.home() and not os.environ.get("CLAUDE_CONFIG_DIR"):
        return folder / ".claude"
    return folder


def _hook_readback(row, roots, target, stable, enabled):
    client, project = row["client"], row.get("project")
    if client not in HOOK_FLAGS:
        return "not_applicable"
    if project:
        base = Path(project)
        paths = [base / name for name in PROJECT_HOOK_FILES[client]]
    else:
        base = _user_config_dir(row)
        paths = user_hook_files(client, base)
    required = hook_templates(hook_definition(client, str(stable), target)) if enabled else {}
    verified = set()
    for path in paths:
        _, _, hooks, pending = _scan_hook_file(path, str(path), client, Path(project) if project else base, roots)
        if pending:
            return "unverified"
        for hook in hooks:
            if hook.identity.reason:
                return "unverified"
            argv = shlex.split(hook.item["command"])
            root = (base / Path(_options(argv, "--state-dir")[0]).expanduser()).resolve()
            if Path(argv[0]) != stable or root != target:
                return "pending"
            if not enabled or (not hook.identity.legacy and not _template_reason(client, hook, required.get(hook.slot))):
                verified.add(hook.slot)
    if enabled:
        return "verified" if required and required.keys() <= verified else "pending"
    return "verified" if verified else "absent"


def _skill_readback(row, install):
    project, client = row.get("project"), row["client"]
    if project:
        base = Path(project)
        paths = [base / name / "agent-chancery" for name in {
            "claude": (".claude/skills",), "codex": (".agents/skills",),
            "kimi": (".kimi-code/skills", ".agents/skills"),
        }.get(client, ())]
    else:
        folder = _user_config_dir(row)
        if client == "dsh" and folder.parent.name == "profiles":
            folder = folder.parent.parent
        paths = [(Path.home() / ".agents" if client == "codex" else folder) / "skills/agent-chancery"]
    managed = managed_skill(install)
    visible = [path for path in paths if path.exists() or path.is_symlink()]
    if not visible:
        return "absent"
    return "verified" if all(path.is_symlink() and path.readlink() == managed
                             and (path / "SKILL.md").is_file() for path in visible) else "pending"


def registration_readback(install, report, target, *, policy_bytes=None):
    policy = parse_policy(policy_bytes) if policy_bytes is not None else None
    planned = report["registrations"]
    projects = report["approval"]["projects"]
    live = {_key(row): (row, entry) for row, entry in observe_registrations(install, projects, known=planned)}
    prior_roots = set(report["approval"]["source_roots"])
    roots = frozenset([*map(Path, prior_roots), target])
    stable = stable_entry(install)
    results = []
    for key, reference in {_key(row): row for row in planned if row["disposition"] == "rebind"}.items():
        row, entry = live.pop(key, ({}, None))
        result = {name: reference[name] for name in ("client", "scope", "location")}
        result.update(status="pending", state_dir=row.get("state_dir"), launch=row.get("launch"))
        if (row.get("status") == "observed" and row["state_dir"] == str(target)
                and row.get("launch") == "stable"):
            try:
                settings = serve_settings(entry)
                route = settings.get("route_id")
                if (settings.get("caller_family", row["client"]) == row["client"]
                        and route == reference.get("route_id")
                        and _permission_matches(entry, reference, report.get("routes", ()), policy)):
                    result["mcp"] = "verified"
                    result["route_id"] = route
                    result["hooks"] = _hook_readback(row, roots, target, stable, settings.get(HOOK_FLAGS.get(row["client"])))
                    result["skill"] = _skill_readback(row, install)
                    if all(result[key] in {"verified", "absent", "not_applicable"} for key in ("hooks", "skill")):
                        result["status"] = "verified"
                else:
                    result["mcp"] = "route_mismatch"
            except (OSError, ProjectError, ValueError):
                result["mcp"] = "unverified"
        results.append(result)
    for row, _ in live.values():
        if row["status"] == "unverified" or (row["status"] == "observed" and row["state_dir"] in
                                            {*prior_roots, str(target)}):
            results.append({**row, "status": "unapproved"})
    return results
