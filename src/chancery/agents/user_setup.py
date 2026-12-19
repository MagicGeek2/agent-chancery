"""Plan, back up, and configure user-scope caller registrations."""

from contextlib import closing
from dataclasses import dataclass, field
from hashlib import sha256
import json
import os
from pathlib import Path
import sys
from uuid import uuid4

from chancery.common import ToolError, dumps
from chancery.policy.config import parse_policy
from chancery.policy.store import inspect_policy
from chancery.release import PROJECT_MCP, _registration_inventory, install_lock
from chancery.state.classify import MODEB_FORMAT
from chancery.state.generation import open_state
from chancery.state.policy_file import INITIAL_POLICY_WITH_AGY
from chancery.state import StateError

from .installation import (REVIEW_SKILL_NAME, SKILL_NAME, SkillConflict, SkillInventory, entry_identity, hook_definition,
                           link_target, managed_skill, plan_user_hooks, project_hook_candidates, registration_preview,
                           external_skill, skill_copy_files, verified_skill_copy, write_skill_link)
from .project import (ProjectError, ProjectPending, SERVER_NAME, _read_file, _serve_options, atomic_write,
                      serve_settings)
from .routes import path_failure
from .setup_programs import NODE_OPTIONS, refreshed_path, setup_program
from .user_settings import PROJECT_SKILL_ROOTS, ConfigEdit, RegistrationFile, user_locations


SKILL_FIELDS = {SKILL_NAME: "skill", REVIEW_SKILL_NAME: "review_skill"}
REGISTRATION_FLAGS = {"state_dir", "caller_family", "route_id"}
HOST_MCP_CHECK = {
    "claude": "claude mcp get agent_chancery",
    "codex": "codex mcp get agent_chancery --json",
    "kimi": "新开 Kimi 终端会话，运行 /mcp",
    "dsh": "重开选定的 DSH profile，在该宿主调用机枢院 info()",
    "agy": "重开 Antigravity CLI，在该宿主调用机枢院 info()",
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
    skill_backups: dict[Path, SkillConflict] = field(default_factory=dict)
    planned: dict = field(default_factory=dict)
    unapproved_routes: list[str] = field(default_factory=list)

    def edit(self, change):
        previous = self.changes.get(change.path)
        if previous:
            change = ConfigEdit(change.path, previous.before, change.after,
                                [*previous.fragments, *change.fragments])
        self.changes[change.path] = change


def _project_root(project):
    return next((path for path in (project, *project.parents) if (path / ".git").exists()), project)


def _skill_path(path):
    return path.parent.resolve() / path.name


def _skill_conflicts(project, spec, name, primary_paths, inventory):
    target = managed_skill(inventory.install, name)
    primary = _skill_path(spec.skill.with_name(name))
    candidates = {primary: "user"}
    for alias in spec.legacy_skills:
        candidates.setdefault(_skill_path(alias.with_name(name)), "user")
    for ancestor in (project, *project.parents):
        for directory in PROJECT_SKILL_ROOTS[spec.client]:
            skill = ancestor / directory / name
            for candidate in (skill, skill.with_suffix(".md")) if spec.client == "dsh" else (skill,):
                path = _skill_path(candidate)
                if path not in primary_paths:
                    candidates.setdefault(path, "project")
    rows, conflicts = [], {}
    for path, scope in candidates.items():
        if path == primary:
            if external_skill(path, inventory.install):
                continue
            if spec.client != "agy" and path.is_symlink() and os.readlink(path) == str(target):
                continue
            if spec.client == "agy" and (existing := verified_skill_copy(path)) and existing == skill_copy_files(target):
                continue
        if conflict := inventory.conflict(path):
            conflicts[path] = conflict
            rows.append({**conflict.describe(), "scope": scope, "primary": path == primary, "skill": name})
    return rows, conflicts


def _project_conflicts(project, client, roots, skill_rows, install):
    project_root = _project_root(project)
    shadows, overlays = [], []
    for row in skill_rows:
        if row["scope"] != "project":
            continue
        path = Path(row["path"])
        candidate = path / "SKILL.md" if path.is_dir() else path
        skill_target = managed_skill(install, row["skill"])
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


def _user_entry(client, entry, root, command, routes, path, identifier, hooks):
    argv = ["serve", "--state-dir", str(root), "--caller-family", client]
    if identifier:
        argv.extend(["--route-id", identifier])
    options = list(_serve_options(entry)) if entry else []
    old_options = dict(options)
    retired = set()
    for key, value in options:
        if key in REGISTRATION_FLAGS:
            continue
        if key in NODE_OPTIONS:
            program = setup_program(NODE_OPTIONS[key], value)
            if program != value:
                retired.add(str(Path(value).expanduser().parent))
                value = program
        flag = "--" + key.replace("_", "-")
        argv.extend([flag] if value is True else [flag, value])
    for family, route in routes.items():
        if route.path and f"{family}_binary" not in old_options:
            argv.extend([f"--{family}-binary", route.path])
    for family in ("codex", "dsh", "grok"):
        if family in routes and f"{family}_home" not in old_options:
            argv.extend([f"--{family}-home", routes[family].home])
    hook_flag = {"claude": "claude_hook_wake", "codex": "codex_desktop_notify"}.get(client)
    if hooks and hook_flag and not old_options.get(hook_flag):
        argv.append("--" + hook_flag.replace("_", "-"))
    if hooks and client == "codex" and "codex_queue_binary" not in old_options:
        argv.extend(["--codex-queue-binary", routes["codex"].path])
    prior_env = (entry or {}).get("env", {})
    desired = {"command": str(command), "args": argv, "env": dict(prior_env)}
    desired["env"]["PATH"] = refreshed_path(prior_env.get("PATH"), path, retired)
    if client == "claude":
        desired["type"] = "stdio"
    elif client == "dsh":
        desired.update(serverName=SERVER_NAME, transport="stdio")
    return desired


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


def _plan_skill_links(plan, spec, install, names, approved, skill_rows):
    links, report = [], {}
    if not names:
        return [], {field: {"status": "skipped", "reason": "skip_skills_requested"} for field in SKILL_FIELDS.values()}
    blocked = {row["skill"] for row in skill_rows if row["primary"] and Path(row["path"]) not in approved}
    for name in names:
        path = spec.skill.with_name(name)
        primary = _skill_path(path)
        target = managed_skill(install, name)
        if external := external_skill(primary, install):
            report[SKILL_FIELDS[name]] = external
            continue
        if name in blocked:
            raise ProjectPending(f"Review the same-name user skill {name} before replacing it")
        if not (target / "SKILL.md").is_file():
            raise ProjectPending(f"Stage and activate a release containing the bundled {name} skill")
        if spec.client == "agy":
            contents = skill_copy_files(target)
            changed = primary in approved or verified_skill_copy(primary) != contents
            if changed:
                for relative, data in contents.items():
                    plan.edit(ConfigEdit(primary / relative, None, data, [{"skill_copy": name}]))
            report[SKILL_FIELDS[name]] = {"path": str(path), "method": "verified_copy",
                                          "status": "planned" if changed else "unchanged"}
            continue
        before = None if primary in approved else link_target(primary)
        changed = before != str(target)
        if changed:
            links.append(LinkEdit(primary, before, str(target)))
        report[SKILL_FIELDS[name]] = {"path": str(path), "before": before, "after": str(target)}
        if name == REVIEW_SKILL_NAME:
            report["review_skill"].update(source=str(target / "SKILL.md"),
                                          status="planned" if changed else "unchanged")
    return links, report


def _client_plan(plan, spec, command, root, project, routes, path, opts, approved, skill_rows, skill_names, policy_routes):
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
    install = command.parent.parent
    links, skills = _plan_skill_links(plan, spec, install, skill_names, approved, skill_rows)
    identifier = existing.get("route_id")
    if identifier is None and policy_routes:
        identity = "\0".join((spec.client, "user", str(spec.mcp), SERVER_NAME)).encode()
        identifier = f"{spec.client}-user-{sha256(identity).hexdigest()[:24]}"
        if identifier not in policy_routes:
            plan.unapproved_routes.append(identifier)
    roots = [root] if old_root is None else [root, old_root]
    hooks = _hooks(plan, spec, command, root, roots, opts.skip_user_hook_scan)
    desired = _user_entry(spec.client, entry, root, command, routes, path, identifier,
                          spec.hook_root and hooks["status"] == "planned")
    mcp = registration_preview(entry or {}, desired, manage_path=True)
    if mcp["status"] == "needs_review":
        raise ProjectPending(mcp["reason"])
    if mcp["fields"]:
        earlier = plan.changes.get(spec.mcp)
        if earlier:
            settings = RegistrationFile(spec.client, spec.mcp, source=earlier.after)
        plan.edit(settings.edit(desired, mcp["fields"]))
    plan.links.extend(links)
    plan.planned[spec.client] = (spec, desired, identifier)
    return {
        "status": "needs_review" if hooks["status"] == "needs_review" else "planned",
        "registration": {"path": str(spec.mcp), "state_dir": str(root), "route_id": identifier, **mcp},
        **skills, "hooks": hooks,
        "project_conflicts": _project_conflicts(project, spec.client, roots, skill_rows, install),
        "native_readback": {"status": "disabled" if entry and entry.get("enabled") is False else "pending",
                            "next": HOST_MCP_CHECK[spec.client]},
    }


def _build_plan(opts, install, root, project, routes, path, *, policy_routes):
    from .routes import resolve_routes

    locations = user_locations(Path.home(), resolve_routes({}, cwd=project), profile=opts.dsh_profile)
    command = install / "bin/chancery"
    if path_failure(command):
        raise ProjectError("Stage the stable bin/chancery entry before planning user setup")
    inventory = _registration_inventory(install)["registrations"]
    recorded = {row["location"]: row for row in inventory}
    plan = SetupPlan({"scope": "user", "state_dir": str(root), "dry_run": opts.dry_run, "clients": {}})
    selected = tuple(dict.fromkeys(opts.client or locations))
    skill_names = () if opts.skip_skills else tuple(SKILL_FIELDS)
    if opts.skip_skills:
        plan.report["skill_installation"] = {"status": "skipped", "reason": "skip_skills_requested"}
    primary_paths = {_skill_path(spec.skill.with_name(name)) for spec in locations.values() for name in skill_names}
    approval_paths = {_skill_path(Path(path).expanduser().absolute()) for path in opts.backup_legacy_skill}
    skills = SkillInventory(install)
    for client in selected:
        spec = locations[client]
        skill_rows = []
        try:
            conflicts = {}
            for name in skill_names:
                rows, found = _skill_conflicts(project, spec, name, primary_paths, skills)
                skill_rows.extend(rows)
                conflicts.update(found)
            approved = {path: conflict for path, conflict in conflicts.items()
                        if path in approval_paths and conflict.can_backup}
            if client == "agy":
                for name in skill_names:
                    primary = _skill_path(spec.skill.with_name(name))
                    if (old := conflicts.get(primary)) and old.kind in ("managed_link", "verified_copy"):
                        approved[primary] = old
            if path_failure(routes[client].path):
                result = {"status": "not_installed"}
            else:
                result = _client_plan(plan, spec, command, root, project, routes, path, opts, approved,
                                      skill_rows, skill_names, policy_routes)
                plan.skill_backups.update(approved)
        except ProjectError as exc:
            result = {"status": "needs_review", "reason": str(exc)}
        result["skill_conflicts"] = skill_rows
        plan.report["clients"][client] = result
    if rejected := approval_paths - plan.skill_backups.keys():
        plan.report["skill_backup_rejected"] = sorted(map(str, rejected))
    if plan.skill_backups:
        plan.report["skill_backups_planned"] = sorted(map(str, plan.skill_backups))
    for client, (spec, _, _) in plan.planned.items():
        recorded[str(spec.mcp)] = {"client": client, "scope": "user", "location": str(spec.mcp), "state_dir": str(root)}
    inventory_file = install / "registrations.json"
    before = _read_file(inventory_file)
    after = (dumps(list(recorded.values())) + "\n").encode()
    if plan.planned and inventory != list(recorded.values()):
        plan.edit(ConfigEdit(inventory_file, before, after, [{"registrations": inventory}]))
    return plan


def _permission_preflight(policy):
    from chancery.policy.config import PERMISSION_MODES
    from chancery.policy.presentation import permission_dimensions

    return {"status": "observed", "permissions": {
        provider: {
            "default": rule.default, "allowed": list(rule.allowed), "source": rule.source,
            "options": {mode: permission_dimensions(provider, mode) for mode in PERMISSION_MODES[provider]},
        } for provider, rule in policy.permissions.items()
    }, **({"diagnostics": list(policy.diagnostics)} if policy.diagnostics else {})}


def _backup(install, plan):
    files = [{"path": str(edit.path), "changes": edit.fragments,
              "updated_sha256": sha256(edit.after).hexdigest()} for edit in plan.changes.values()]
    links = [{"path": str(edit.path), "previous": edit.before, "installed": edit.after} for edit in plan.links]
    if not files and not links and not plan.skill_backups:
        return None, {}
    directory = install / "setup-backups"
    location = directory / (uuid4().hex + ".json")
    backups = {}
    if plan.skill_backups:
        contents = location.with_suffix(".skills")
        if directory.resolve() != directory or any(
            contents.is_relative_to(path.parent) for path in plan.skill_backups
        ):
            raise ProjectError("Choose a private setup backup location outside the skill discovery directories")
        directory.mkdir(mode=0o700, exist_ok=True)
        contents.mkdir(mode=0o700)
        backups = {path: contents / str(index) for index, path in enumerate(plan.skill_backups)}
    moved = [{**plan.skill_backups[path].describe(), "backup": str(destination)}
             for path, destination in backups.items()]
    data = {"files": files, "links": links, "skill_backups": moved}
    atomic_write(location, (dumps(data) + "\n").encode(), expected=None)
    return location, backups


def _prepare_parent(path, directories):
    missing = []
    for parent in path.parents:
        if parent.exists():
            break
        missing.append(parent)
    for parent in reversed(missing):
        try:
            parent.mkdir(mode=0o700)
        except FileExistsError:
            continue
        directories.append((parent, entry_identity(parent)[:3]))


def _apply(install, plan, *, readback=None):
    if not plan.planned:
        plan.report["files_changed"] = []
        return
    expected_release = (install / "current").resolve(strict=True)
    if any(not (Path(link.after) / "SKILL.md").is_file() for link in plan.links):
        raise ProjectError("Stage and activate the Chancery release containing the bundled skill before writing")
    backup, skill_backups = _backup(install, plan)
    if backup:
        plan.report["backup"] = str(backup)
    written = plan.report["files_changed"] = []
    operations, directories = [], []
    try:
        skills = SkillInventory(install)
        for path, destination in skill_backups.items():
            conflict = plan.skill_backups[path]
            if skills.conflict(path) != conflict:
                raise ProjectError("A legacy skill changed after planning setup. Review a fresh preview.")
            path.rename(destination)
            operations.append((conflict, None))
            written.append(str(path))
        for edit in plan.links:
            _prepare_parent(edit.path, directories)
            write_skill_link(edit.path, edit.after, expected=edit.before)
            operations.append((edit, entry_identity(edit.path)))
            written.append(str(edit.path))
        for edit in plan.changes.values():
            if edit.fragments and "skill_copy" in edit.fragments[0] and edit.path.parent.resolve() != edit.path.parent:
                raise ProjectError("A local skill directory changed during setup")
            _prepare_parent(edit.path, directories)
            atomic_write(edit.path, edit.after, expected=edit.before)
            operations.append((edit, entry_identity(edit.path)))
            written.append(str(edit.path))
        if readback is not None:
            readback(expected_release)
            if (install / "current").resolve(strict=True) != expected_release:
                raise ProjectError("The active release changed during setup readback")
            if any(entry_identity(edit.path) != created for edit, created in operations if created is not None):
                raise ProjectError("An applied entry changed during setup readback")
    except Exception:
        pending = []
        for edit, created in reversed(operations):
            try:
                if isinstance(edit, SkillConflict):
                    for directory, identity in reversed(directories.copy()):
                        if directory.is_relative_to(edit.path) and entry_identity(directory)[:3] == identity:
                            directory.rmdir()
                            directories.remove((directory, identity))
                    destination = skill_backups[edit.path]
                    if os.path.lexists(edit.path) or not edit.backup_unchanged(destination):
                        raise ProjectError("The original location or skill backup changed during setup")
                    destination.rename(edit.path)
                else:
                    if entry_identity(edit.path) != created:
                        raise ProjectError("The entry changed after setup wrote it")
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
        for directory, identity in reversed(directories):
            try:
                if entry_identity(directory)[:3] == identity:
                    directory.rmdir()
                else:
                    pending.append(str(directory))
            except FileNotFoundError:
                pass
            except OSError:
                pending.append(str(directory))
        plan.report["recovery_pending"] = list(dict.fromkeys(pending))
        plan.report["files_changed"] = list(dict.fromkeys(written))
        plan.report["skill_backups"] = [
            {"path": str(path), "backup": str(destination)}
            for path, destination in skill_backups.items() if os.path.lexists(destination)
        ]
        for report in plan.report.get("clients", {}).values():
            if report["status"] == "installed":
                report["status"] = "rollback_pending" if pending else "rolled_back"
        raise
    if skill_backups:
        written[:] = dict.fromkeys(written)
        plan.report["skill_backups"] = [{"path": str(path), "backup": str(destination)}
                                         for path, destination in skill_backups.items()]
    for client in plan.report.get("clients", {}).values():
        for field in SKILL_FIELDS.values():
            if client.get(field, {}).get("status") == "planned":
                client[field]["status"] = "installed"


def _read_skill(path, target, active):
    if link_target(path) != str(target):
        raise ProjectError("Saved skill link differs from the approved plan")
    source = (path / "SKILL.md").resolve(strict=True)
    if not source.is_relative_to(active) or not source.is_file():
        raise ProjectError("The active release changed after applying setup")
    return source


def _read_back(plan, project, install, active, self_check, *, root_id=None):
    for client, (spec, desired, identifier) in plan.planned.items():
        report = plan.report["clients"][client]
        try:
            entry = RegistrationFile(client, spec.mcp).entry()
            if not entry or any(entry[key] != desired[key] for key in desired):
                raise ProjectError("Saved MCP registration differs from the approved plan")
            skills = {}
            for name, field in SKILL_FIELDS.items():
                item = report.get(field)
                if item is None or item.get("status") == "skipped":
                    continue
                path = spec.skill.with_name(name)
                if item.get("status") == "external_managed":
                    if external_skill(_skill_path(path), install) != item:
                        raise ProjectError("The externally managed skill changed during setup")
                    continue
                target = managed_skill(install, name)
                if item.get("method") == "verified_copy":
                    if verified_skill_copy(path) != skill_copy_files(target):
                        raise ProjectError("Saved local skill differs from the active release")
                    source = path / "SKILL.md"
                else:
                    source = _read_skill(path, target, active)
                skills.update({field + "_source": str(source), field + "_sha256": sha256(source.read_bytes()).hexdigest()})
            for change in report["hooks"]["changes"]:
                edit = plan.changes[Path(change["file"])]
                if _read_file(edit.path) != edit.after:
                    raise ProjectError("Saved hook settings differ from the approved plan")
            info, _, proof = self_check(entry, project, client, root_id, expected_release=active, read_policy=True)
            root_id = info["state_root_id"]
        except (OSError, RuntimeError, ValueError, KeyError, TypeError, StopIteration) as exc:
            report.update(status="readback_failed", readback={"status": "failed", "reason": str(exc)})
            continue
        report.update(status="installed", readback={
            "status": "passed", **proof, "state_root_id": info["state_root_id"],
            "server_version": info["server_version"], "route_id": identifier,
            "registration_path": str(spec.mcp), **skills,
        })
    if any(row["status"] == "readback_failed" for row in plan.report["clients"].values()):
        raise ProjectError("The final setup readback failed. See the affected clients and rollback results.")


def run_user_setup(opts, *, classification):
    from chancery.setup import _prepare_routes, self_check

    report = {"scope": "user", "dry_run": opts.dry_run}
    try:
        if classification.reason:
            raise ProjectError(classification.reason)
        configured_install = opts.install_dir or os.environ.get("CHANCERY_INSTALL_DIR")
        if not configured_install:
            raise ProjectError("Run user setup from the stable entry or give --install-dir")
        project = Path(opts.project).expanduser().resolve(strict=True)
        install = Path(configured_install).expanduser().resolve(strict=True)
        root = classification.root
        routes, _, _, path = _prepare_routes(project, root)
        with install_lock(install, exclusive=not opts.dry_run):
            policy = (inspect_policy(root)[1].document if classification.kind == MODEB_FORMAT
                      else parse_policy(INITIAL_POLICY_WITH_AGY))
            plan = _build_plan(opts, install, root, project, routes, path, policy_routes=policy.routes)
            report = plan.report
            root_id = classification.state_root_id
            report.update(generation_format=MODEB_FORMAT, state_root_id=root_id,
                          permission_preflight=_permission_preflight(policy))
            if plan.unapproved_routes:
                report["unapproved_routes"] = plan.unapproved_routes
            unapproved = sorted(set(opts.allow_permission) - set(policy.permissions["codex"].allowed))
            if unapproved:
                report["unapproved_codex_permissions"] = unapproved
            if report.get("skill_backup_rejected"):
                raise ProjectError("Review the listed skill paths. Only verified legacy entries can be backed up.")
            if not opts.dry_run:
                print(dumps({"setup_preview": report}), file=sys.stderr, flush=True)
                if any(row["status"] == "needs_review" for row in report["clients"].values()):
                    raise ProjectError("Review the reported user settings before applying setup")
                if plan.unapproved_routes or unapproved:
                    raise ProjectError("Approve the listed routes or permissions in policy before applying setup")
                if plan.planned:
                    with closing(open_state(root)) as state:
                        actual_id = state.generation.state_root_id
                        if root_id is not None and root_id != actual_id:
                            raise StateError("The state root changed after preflight. Recheck it and retry.")
                        root_id = report["state_root_id"] = actual_id
                _apply(install, plan, readback=lambda active: _read_back(
                    plan, project, install, active, self_check, root_id=root_id,
                ))
    except (OSError, ProjectError, StateError, ToolError, ValueError) as exc:
        report["error"] = str(exc)
    print(json.dumps(report, ensure_ascii=False))
    return int("error" in report or any(row.get("status") == "readback_failed" for row in report.get("clients", {}).values()))
