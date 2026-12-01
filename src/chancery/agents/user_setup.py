"""Plan, back up, and configure the four user-scope caller registrations."""

from dataclasses import dataclass, field
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from uuid import uuid4

from chancery.common import dumps
from chancery.features import agy_enabled
from chancery.release import PROJECT_MCP, _read_current, _registration_inventory, install_lock
from chancery.state import StateError
from chancery.state.archive import parse_json

from .installation import (hook_definition, link_target, managed_skill, plan_user_hooks, project_hook_candidates,
                           registration_preview, write_skill_link)
from .migration import legacy_report, policy_approves, policy_import, policy_routes, route_id
from .project import (ProjectError, ProjectPending, SERVER_NAME, _read_file, _serve_options, atomic_write,
                      serve_settings)
from .routes import path_failure
from .user_settings import ConfigEdit, RegistrationFile, user_locations


SKILL_NAME = "agent-chancery"
POLICY_FLAGS = {"codex_allow_permission", "kimi_permission_mode", "dsh_permission_policy"}
REGISTRATION_FLAGS = {"state_dir", "caller_family", "route_id"}
PROJECT_SKILLS = {
    "claude": (".claude/skills",),
    "codex": (".agents/skills",),
    "kimi": (".kimi-code/skills", ".agents/skills"),
    "dsh": (".dsh/skills", ".agents/skills"),
}
HOST_MCP_CHECK = {
    "claude": "claude mcp get agent_chancery",
    "codex": "codex mcp get agent_chancery --json",
    "kimi": "新开 Kimi 终端会话，运行 /mcp",
    "dsh": "重开选定的 DSH profile，在该宿主调用机枢院 info()",
}


@dataclass(frozen=True)
class LinkEdit:
    path: Path
    before: str | None
    after: str


@dataclass
class SetupPlan:
    report: dict
    changes: dict[Path, ConfigEdit] = field(default_factory=dict)
    links: list[LinkEdit] = field(default_factory=list)
    legacy: dict = field(default_factory=dict)
    planned: dict = field(default_factory=dict)
    new_bindings: list[str] = field(default_factory=list)

    def edit(self, change):
        previous = self.changes.get(change.path)
        if previous:
            change = ConfigEdit(change.path, previous.before, change.after,
                                [*previous.fragments, *change.fragments])
        self.changes[change.path] = change


def _project_root(project):
    return next((path for path in (project, *project.parents) if (path / ".git").exists()), project)


def _project_conflicts(project, client, roots, skill_target):
    project_root = _project_root(project)
    shadows, overlays = [], []
    for directory in PROJECT_SKILLS[client]:
        skill = project_root / directory / SKILL_NAME
        for candidate in (skill / "SKILL.md", skill.with_suffix(".md")) if client == "dsh" else (skill / "SKILL.md",):
            if candidate.is_file() and not candidate.resolve().is_relative_to(skill_target.resolve()):
                shadows.append(str(candidate))
    relative = PROJECT_MCP.get(client)
    if relative and (path := project_root / relative).exists():
        try:
            if RegistrationFile(client, path).entry() is not None:
                overlays.append(str(path))
        except (OSError, ProjectError):
            overlays.append(str(path))
    return {
        "project": str(project_root), "skill_shadow": shadows, "mcp_override": overlays,
        "possible_double_hooks": project_hook_candidates(project_root, roots, client),
    }


def _old_root(entry, options):
    configured = options.get("state_dir")
    if configured is None:
        raise ProjectPending("The existing registration does not name a state root")
    root = Path(configured).expanduser()
    working_dir = entry.get("cwd")
    if not root.is_absolute() and (not isinstance(working_dir, str) or not Path(working_dir).is_absolute()):
        raise ProjectPending("The old user registration uses a root relative to the project. Check the binding first.")
    return ((Path(working_dir) / root) if not root.is_absolute() else root).resolve()


def _project_migration(plan, project, clients, source_root):
    if not source_root:
        return
    project = _project_root(project)
    source_root = Path(source_root).expanduser().resolve()
    report = []
    for client in clients:
        relative = PROJECT_MCP.get(client)
        if not relative or not (location := project / relative).is_file():
            continue
        try:
            entry = RegistrationFile(client, location).entry()
            if not entry:
                continue
            options = serve_settings(entry)
            old_root = _old_root({"cwd": str(project), **entry}, options)
            if old_root != source_root:
                continue
            identifier = options.get("route_id") or route_id(client, "project", location, SERVER_NAME)
            if "route_id" not in options:
                plan.legacy[identifier] = {"command": entry["command"], "args": list(entry["args"])}
            report.append({"client": client, "path": str(location), "route_id": identifier, "state_dir": str(old_root)})
        except ProjectError as exc:
            report.append({"client": client, "path": str(location), "reason": str(exc), "status": "needs_review"})
    if report:
        plan.report["project_migration"] = report


def _user_entry(client, entry, first, root, command, routes, path, identifier, hooks):
    argv = ["serve", "--state-dir", str(root), "--caller-family", client]
    if identifier:
        argv.extend(["--route-id", identifier])
    old_options = dict(_serve_options(entry)) if entry else {}
    if entry:
        for key, value in _serve_options(entry):
            if key in REGISTRATION_FLAGS or first and key in POLICY_FLAGS or key == "agy_binary" and not agy_enabled():
                continue
            flag = "--" + key.replace("_", "-")
            argv.extend([flag] if value is True else [flag, value])
    for family, route in routes.items():
        if route.path and f"{family}_binary" not in old_options:
            argv.extend([f"--{family}-binary", route.path])
    for family in ("codex", "dsh"):
        if f"{family}_home" not in old_options:
            argv.extend([f"--{family}-home", routes[family].home])
    hook_flag = {"claude": "claude_hook_wake", "codex": "codex_desktop_notify"}.get(client)
    if hooks and hook_flag and not old_options.get(hook_flag):
        argv.append("--" + hook_flag.replace("_", "-"))
    if hooks and client == "codex" and "codex_queue_binary" not in old_options:
        argv.extend(["--codex-queue-binary", routes["codex"].path])
    prior_env = (entry or {}).get("env", {})
    desired = {"command": str(command), "args": argv, "env": dict(prior_env)}
    desired["env"].setdefault("PATH", path)
    if client == "claude":
        desired["type"] = "stdio"
    elif client == "dsh":
        desired.update(serverName=SERVER_NAME, transport="stdio")
    return desired


def _saved_registration(backup, location):
    try:
        for file in backup["files"]:
            if file["path"] != str(location):
                continue
            for change in file["changes"]:
                if not change.get("registration_existed"):
                    continue
                fields = {field["field"]: field["value"] for field in change["prior_fields"] if field["existed"]}
                if "args" in fields:
                    # The first adoption may have had a stable command already.
                    return {"command": fields.get("command", "chancery"), "args": fields["args"]}
    except (TypeError, AttributeError, KeyError) as exc:
        raise ProjectError("The saved setup backup has an unsupported structure") from exc
    raise ProjectPending("This registration has no pre-cut entry in the supplied setup backup")


def _restored_entry(saved, client, entry, root, command):
    options = list(_serve_options(saved))
    if any(name == "route_id" for name, _ in options):
        raise ProjectPending("The supplied setup backup is not from before route migration")
    argv = ["serve", "--state-dir", str(root), "--caller-family", client]
    for key, value in options:
        if key in REGISTRATION_FLAGS or key == "agy_binary" and not agy_enabled():
            continue
        flag = "--" + key.replace("_", "-")
        argv.extend([flag] if value is True else [flag, value])
    return {"command": str(command), "args": argv, "env": dict(entry.get("env", {}))}


def _hooks(plan, spec, command, root, roots, skip):
    if not spec.hook_root or skip:
        return {"status": "skipped" if skip else "host_background_task", "changes": []}
    definition = hook_definition(spec.client, str(command), root)
    changes, pending, _ = plan_user_hooks(spec.hook_root, roots, spec.client, definition)
    report = {"status": "needs_review" if pending else "planned", "changes": []}
    for change in changes:
        path = spec.hook_root / change.file
        plan.edit(ConfigEdit(path, change.old, change.contents, [change.backup]))
        report["changes"].append({"file": str(path), "install": change.added,
                                  "replace": change.replaced, "remove": change.removed})
    if pending:
        report["pending"] = pending
    return report


def _client_plan(plan, spec, command, root, project, routes, path, recorded, opts, legacy_backup, bind_new,
                 restoring):
    settings = RegistrationFile(spec.client, spec.mcp)
    entry = settings.entry()
    if entry is not None:
        existing = serve_settings(entry)
        if entry.get("type", entry.get("transport", "stdio")) != "stdio" or not isinstance(entry.get("env", {}), dict):
            raise ProjectPending("The old registration uses an incompatible transport or environment")
    else:
        existing = {}
    if spec.overlay and RegistrationFile(spec.client, spec.overlay).entry() is not None:
        raise ProjectPending("The DSH home patch also declares agent_chancery and may override this profile")
    old_root = _old_root(entry, existing) if entry is not None else None
    if opts.from_state_dir and old_root != Path(opts.from_state_dir).expanduser().resolve():
        return {"status": "other_root", "path": str(spec.mcp)}
    identifier = existing.get("route_id")
    first = bool(not restoring and entry is not None and not identifier
                 and (str(spec.mcp) not in recorded or entry["command"] != str(command) or POLICY_FLAGS & existing.keys()))
    if first:
        identifier = route_id(spec.client, "user", spec.mcp, SERVER_NAME)
        plan.legacy[identifier] = {"command": entry["command"], "args": list(entry["args"])}
    elif not restoring and not identifier and bind_new:
        identifier = route_id(spec.client, "user", spec.mcp, SERVER_NAME)
        plan.new_bindings.append(identifier)
    roots = [root] if old_root is None else [root, old_root]
    hooks = _hooks(plan, spec, command, root, roots, opts.skip_user_hook_scan)
    if not restoring:
        desired = _user_entry(spec.client, entry, first, root, command, routes, path, identifier,
                              spec.hook_root and hooks["status"] == "planned")
    else:
        saved = _saved_registration(legacy_backup, spec.mcp) if legacy_backup is not None else entry
        if saved is None:
            raise ProjectPending("Use the old registration or its pre-cut setup backup for this rollback")
        desired = _restored_entry(saved, spec.client, entry, root, command)
        identifier = None
    mcp = registration_preview(entry or {}, desired)
    if mcp["status"] == "needs_review":
        raise ProjectPending(mcp["reason"])
    if mcp["fields"]:
        earlier = plan.changes.get(spec.mcp)
        if earlier:
            settings = RegistrationFile(spec.client, spec.mcp, source=earlier.after)
        plan.edit(settings.edit(desired, mcp["fields"]))
    skill_target = managed_skill(command.parent.parent)
    skill_before = link_target(spec.skill)
    if skill_before != str(skill_target):
        plan.links.append(LinkEdit(spec.skill, skill_before, str(skill_target)))
    plan.planned[spec.client] = (spec, desired, identifier)
    return {
        "status": "needs_review" if hooks["status"] == "needs_review" else "planned",
        "registration": {"path": str(spec.mcp), "state_dir": str(root), "route_id": identifier, **mcp},
        "skill": {"path": str(spec.skill), "before": skill_before, "after": str(skill_target)},
        "hooks": hooks, "project_conflicts": _project_conflicts(project, spec.client, roots, skill_target),
        "native_readback": {"status": "disabled" if entry and entry.get("enabled") is False else "pending",
                            "next": HOST_MCP_CHECK[spec.client]},
    }


def _build_plan(opts, install, root, project, routes, path, *, bind_new=False, restoring=False):
    from .routes import resolve_routes

    locations = user_locations(Path.home(), resolve_routes({}, cwd=project), profile=opts.dsh_profile)
    command = install / "bin/chancery"
    if path_failure(command):
        raise ProjectError("Stage the stable bin/chancery entry before planning user setup")
    inventory = _registration_inventory(install)["registrations"]
    recorded = {row["location"]: row for row in inventory}
    legacy_backup = None
    if opts.legacy_backup:
        backup_bytes = _read_file(Path(opts.legacy_backup).expanduser())
        if not backup_bytes:
            raise ProjectError("The supplied pre-cut setup backup is missing")
        legacy_backup = parse_json(backup_bytes)
        if not isinstance(legacy_backup, dict) or not isinstance(legacy_backup.get("files"), list):
            raise ProjectError("Use the backup produced when adopting the old registrations")
    plan = SetupPlan({"scope": "user", "state_dir": str(root), "dry_run": opts.dry_run, "clients": {}})
    selected = tuple(dict.fromkeys(opts.client or locations))
    for client in selected:
        spec = locations[client]
        try:
            if path_failure(routes[client].path):
                result = {"status": "not_installed"}
            else:
                result = _client_plan(plan, spec, command, root, project, routes, path, recorded, opts, legacy_backup,
                                      bind_new, restoring)
        except ProjectError as exc:
            result = {"status": "needs_review", "reason": str(exc)}
        plan.report["clients"][client] = result
    if not restoring:
        _project_migration(plan, project, selected, opts.from_state_dir)
        if plan.legacy and not bind_new and any(identifier is None for _, _, identifier in plan.planned.values()):
            return _build_plan(opts, install, root, project, routes, path, bind_new=True, restoring=restoring)
    for client, (spec, _, _) in plan.planned.items():
        recorded[str(spec.mcp)] = {"client": client, "scope": "user", "location": str(spec.mcp), "state_dir": str(root)}
    inventory_file = install / "registrations.json"
    before = _read_file(inventory_file)
    after = (dumps(list(recorded.values())) + "\n").encode()
    if plan.planned and inventory != list(recorded.values()):
        plan.edit(ConfigEdit(inventory_file, before, after, [{"registrations": inventory}]))
    return plan


def _policy_plan(plan, opts, active):
    supplied = _read_file(Path(opts.policy_file).expanduser()) if opts.policy_file else active
    if opts.policy_file and supplied is None:
        raise ProjectError("The supplied policy file does not exist")
    if not plan.legacy and not opts.allow_permission and not plan.new_bindings:
        if not opts.legacy_backup:
            plan.report["permission_preflight"] = _permission_preflight(supplied)
        return
    from chancery.policy.config import InvalidPolicy, parse_policy

    candidate, expected, diagnostics = policy_import(supplied, plan.legacy, codex_allowed=opts.allow_permission,
                                                     new_bindings=plan.new_bindings)
    effective, reason = [], None
    if active is not None:
        try:
            policy = parse_policy(active, include_agy=agy_enabled())
            diagnostics = tuple(dict.fromkeys((*diagnostics, *policy.diagnostics)))
            effective = legacy_report(policy, plan.legacy)
        except (InvalidPolicy, ProjectError) as exc:
            reason = str(exc)
    ready = active is not None and not reason and all(item["equal"] for item in effective)
    if ready and opts.allow_permission:
        ready = policy_approves(active, "codex", opts.allow_permission)
    if ready:
        ready = set(plan.new_bindings) <= policy_routes(active).keys()
    plan.report["policy_import"] = {
        "status": "verified" if ready else "requires_migration",
        "candidate_toml": candidate.decode(), "expected": expected, "effective": effective,
        "new_bindings": plan.new_bindings,
        "active_revision": sha256(active).hexdigest() if active is not None else None,
        **({"reason": reason} if reason else {}),
    }
    plan.report["permission_preflight"] = _permission_preflight(candidate, diagnostics=diagnostics)


def _permission_preflight(contents, *, diagnostics=()):
    try:
        from chancery.policy.config import INITIAL_POLICY, PERMISSION_MODES, parse_policy
        from chancery.policy.presentation import permission_dimensions
    except ModuleNotFoundError as exc:
        if exc.name != "chancery.policy":
            raise
        return {"status": "unknown", "reason": "Policy projection is unavailable in this build"}
    policy = parse_policy(INITIAL_POLICY if contents is None else contents, include_agy=agy_enabled())
    diagnostics = tuple(dict.fromkeys((*diagnostics, *policy.diagnostics)))
    return {"status": "observed", "permissions": {
        provider: {
            "default": rule.default, "allowed": list(rule.allowed), "source": rule.source,
            "options": {mode: permission_dimensions(provider, mode) for mode in PERMISSION_MODES[provider]},
        } for provider, rule in policy.permissions.items()
    }, **({"diagnostics": list(diagnostics)} if diagnostics else {})}


def _backup(install, plan):
    files = [{"path": str(edit.path), "changes": edit.fragments,
              "updated_sha256": sha256(edit.after).hexdigest()} for edit in plan.changes.values()]
    links = [{"path": str(edit.path), "previous": edit.before, "installed": edit.after} for edit in plan.links]
    if not files and not links:
        return None
    location = install / "setup-backups" / (uuid4().hex + ".json")
    atomic_write(location, (dumps({"files": files, "links": links}) + "\n").encode(), expected=None)
    return location


def _apply(install, plan):
    if not plan.planned:
        plan.report["files_changed"] = []
        return None
    expected_release = (install / "current").resolve(strict=True)
    if not (managed_skill(install) / "SKILL.md").is_file():
        raise ProjectError("Stage and activate the Chancery release containing the bundled skill before writing")
    backup = _backup(install, plan)
    if backup:
        plan.report["backup"] = str(backup)
    written = plan.report["files_changed"] = []
    operations = []
    try:
        for edit in plan.links:
            write_skill_link(edit.path, edit.after, expected=edit.before)
            operations.append(edit)
            written.append(str(edit.path))
        for edit in plan.changes.values():
            atomic_write(edit.path, edit.after, expected=edit.before)
            operations.append(edit)
            written.append(str(edit.path))
    except (OSError, ProjectError):
        pending = []
        for edit in reversed(operations):
            try:
                if isinstance(edit, LinkEdit):
                    if edit.before is not None:
                        write_skill_link(edit.path, edit.before, expected=edit.after)
                    elif link_target(edit.path) == edit.after:
                        edit.path.unlink()
                    else:
                        raise ProjectError("The link was changed after setup wrote it")
                elif edit.before is not None:
                    atomic_write(edit.path, edit.before, expected=edit.after)
                elif _read_file(edit.path) == edit.after:
                    edit.path.unlink()
                else:
                    raise ProjectError("The settings changed after setup wrote them")
                written.remove(str(edit.path))
            except (OSError, ProjectError):
                pending.append(str(edit.path))
        plan.report["recovery_pending"] = pending
        raise
    return expected_release


def _read_back(plan, project, install, active, self_check, *, prepared=False):
    root_id = None
    for client, (spec, desired, identifier) in plan.planned.items():
        report = plan.report["clients"][client]
        try:
            entry = RegistrationFile(client, spec.mcp).entry()
            if not entry or any(entry[key] != desired[key] for key in desired):
                raise ProjectError("Saved MCP registration differs from the approved plan")
            if link_target(spec.skill) != str(managed_skill(install)):
                raise ProjectError("Saved skill link differs from the approved plan")
            skill = (spec.skill / "SKILL.md").resolve(strict=True)
            if not skill.is_relative_to(active):
                raise ProjectError("The active release changed after applying setup")
            for change in report["hooks"]["changes"]:
                edit = plan.changes[Path(change["file"])]
                if _read_file(edit.path) != edit.after:
                    raise ProjectError("Saved hook settings differ from the approved plan")
            if prepared:
                report.update(status="configured", readback={
                    "status": "configuration_passed", "service": "pending_activation",
                    "registration_path": str(spec.mcp), "route_id": identifier, "skill_source": str(skill),
                })
                continue
            info, _, proof = self_check(entry, project, client, root_id, expected_release=active, read_policy=True)
            root_id = info["state_root_id"]
            policy = proof["policy_readback"]
            imported = [row for row in plan.report.get("policy_import", {}).get("effective", [])
                        if row["route_id"] == identifier]
            if imported:
                if policy["status"] != "observed":
                    raise ProjectError("The migrated registration's effective permissions could not be read from the service")
                for row in imported:
                    readback = policy["permissions"].get(row["provider"], {}).get("effective", {})
                    if sorted(readback.get("allowed", [])) != row["after"] or readback.get("default") != row["resolved_default"]:
                        raise ProjectError("The service's effective permissions differ from the legacy import report")
        except (OSError, ProjectError, ValueError, KeyError) as exc:
            report.update(status="readback_failed", readback={"status": "failed", "reason": str(exc)})
            continue
        report.update(status="installed", readback={
            "status": "passed", **proof, "state_root_id": info["state_root_id"],
            "server_version": info["server_version"], "route_id": identifier,
            "skill_source": str(skill), "skill_sha256": sha256(skill.read_bytes()).hexdigest(),
            "registration_path": str(spec.mcp),
        })


def run_user_setup(opts):
    from chancery.setup import _prepare_routes, self_check
    from chancery.state.cutover import prepared_receipt
    from chancery.state.maintenance import MARKER

    report = {"scope": "user", "dry_run": opts.dry_run}
    try:
        configured_install = opts.install_dir or os.environ.get("CHANCERY_INSTALL_DIR")
        if not configured_install:
            raise ProjectError("Run user setup from the stable entry or give --install-dir")
        project = Path(opts.project).expanduser().resolve(strict=True)
        install = Path(configured_install).expanduser().resolve(strict=True)
        root = Path(opts.state_dir).expanduser().resolve()
        if opts.legacy_backup and (
            not opts.from_state_dir or Path(opts.from_state_dir).expanduser().resolve() == root
        ):
            raise ProjectError("Name the affected new root and a separate restored old root for legacy rebind")
        routes, _, _, path = _prepare_routes(project, root)
        with install_lock(install, exclusive=not opts.dry_run):
            prepared = prepared_receipt(root)
            if prepared is None and os.path.lexists(root / MARKER):
                raise ProjectError("Use the cutover receipt to recover this paused or sealed state root")
            restoring = bool(opts.legacy_backup or prepared and prepared.get("rollback_id"))
            active_policy = _read_file(root / "policy.toml") if not restoring else None
            bind_new = bool(policy_routes(active_policy)) if active_policy else False
            plan = _build_plan(opts, install, root, project, routes, path, bind_new=bind_new, restoring=restoring)
            report = plan.report
            if not restoring:
                _policy_plan(plan, opts, active_policy)
            if prepared is not None:
                report["cutover"] = {"cut_id": prepared["cut_id"], "status": "paused"}
                approved = {(row["client"], row["location"]) for row in prepared["registrations"]
                            if row["scope"] == "user" and row["disposition"] == "rebind"}
                if any((client, str(spec.mcp)) not in approved for client, (spec, _, _) in plan.planned.items()):
                    raise ProjectError("Select only the user registrations approved for this cutover")
                if (str(install) != prepared["pointer"]["install_dir"]
                        or _read_current(install) != prepared["pointer"]["current"]):
                    raise ProjectError("Use the installation and confirmed current from the cutover receipt")
            if not opts.dry_run:
                print(dumps({"setup_preview": report}), file=sys.stderr, flush=True)
                if any(row["status"] == "needs_review" for row in report["clients"].values()):
                    raise ProjectError("Review the reported user settings before applying setup")
                if report.get("policy_import", {}).get("status") == "requires_migration":
                    raise ProjectError("Import and verify the old route permissions before binding this registration")
                active = _apply(install, plan)
        if not opts.dry_run:
            _read_back(plan, project, install, active, self_check, prepared=prepared is not None)
    except (OSError, ProjectError, StateError, ValueError) as exc:
        report["error"] = str(exc)
    print(json.dumps(report, ensure_ascii=False))
    return int("error" in report or any(row.get("status") == "readback_failed" for row in report.get("clients", {}).values()))
