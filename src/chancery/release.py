"""Switch the installed program pointer without opening a service or state root."""

import argparse
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import sys
import tomllib
from uuid import uuid4


VERSION_NAME = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._+\-]*\Z")
REGISTRATION_FIELDS = {"client", "scope", "location", "state_dir"}
CLIENTS = {"claude", "codex", "kimi", "dsh", "agy"}
PROJECT_MCP = {"claude": ".mcp.json", "codex": ".codex/config.toml", "kimi": ".kimi-code/mcp.json"}
SERVER = "agent_chancery"


def stable_entry(install=None):
    """The stable launcher sets this environment before executing a release."""
    install = install if install is not None else os.environ.get("CHANCERY_INSTALL_DIR")
    return Path(install).expanduser().resolve() / "bin/chancery" if install else None


def _version_target(version):
    if not VERSION_NAME.fullmatch(version):
        raise ValueError("A release version must be a single directory name")
    return f"releases/{version}"


def _target(install, version):
    relative = _version_target(version)
    directory = install / relative
    if directory.is_symlink() or directory.parent.is_symlink():
        raise ValueError("A release must be staged in its own directory under releases/")
    for program in ("bin/python", "bin/chancery"):
        path = directory / program
        if not path.is_file() or not os.access(path, os.X_OK):
            raise ValueError(f"Stage an executable {program} in {relative} before switching")
    return relative


def _read_current(install):
    pointer = install / "current"
    try:
        target = os.readlink(pointer)
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise ValueError("current must be a symbolic link") from exc
    prefix, _, version = target.partition("/")
    if prefix != "releases" or target != _version_target(version):
        raise ValueError("current must point to releases/<version>")
    return target


def installed_pointer(install):
    with install_lock(install, exclusive=False):
        return _read_current(install)


def _registration_inventory(install):
    # Setup records only addresses and roots, never config or credentials.
    path = install / "registrations.json"
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return {"status": "missing", "registrations": []}
    if not stat.S_ISREG(mode):
        raise ValueError("The registration inventory must be a regular file")
    rows = json.loads(path.read_bytes())
    if not isinstance(rows, list):
        raise ValueError("The registration inventory must be a list")
    for row in rows:
        if (not isinstance(row, dict) or row.keys() != REGISTRATION_FIELDS
                or not all(isinstance(value, str) and value and value.isprintable() for value in row.values())
                or row["client"] not in CLIENTS or row["scope"] not in {"user", "project"}):
            raise ValueError("The registration inventory contains an invalid entry")
    return {"status": "recorded", "registrations": rows}


def _user_locations():
    home = Path.home()
    claude = Path(os.environ.get("CLAUDE_CONFIG_DIR") or home).expanduser()
    codex = Path(os.environ.get("CODEX_HOME") or home / ".codex").expanduser()
    kimi = Path(os.environ.get("KIMI_CODE_HOME") or home / ".kimi-code").expanduser()
    dsh = Path(os.environ.get("DSH_HOME") or home / ".dsh").expanduser()
    yield "claude", claude / ".claude.json"
    yield "codex", codex / "config.toml"
    yield "kimi", kimi / "mcp.json"
    yield "agy", home / ".gemini/config/mcp_config.json"
    yield "dsh", dsh / "cordis.patch.yml"
    profiles = dsh / "profiles"
    try:
        directories = sorted(profiles.iterdir())
    except FileNotFoundError:
        return
    except OSError:
        yield "dsh", profiles
        return
    for directory in directories:
        yield "dsh", directory / "cordis.patch.yml"


def _addresses(projects, recorded, known):
    rows = {}

    def add(client, scope, location, project=None, saved=None):
        path = Path(location).expanduser()
        item = {"client": client, "scope": scope, "location": str(path.absolute())}
        if project is not None:
            item["project"] = str(project)
        # Preserve the recorded root if the configuration is temporarily unavailable.
        rows[(client, item["location"])] = (item, saved)

    for client, path in _user_locations():
        add(client, "user", path)
    for row in [*recorded, *known]:
        path = Path(row["location"]).expanduser()
        if not path.is_absolute():
            continue
        project = row.get("project")
        if project is None and row["scope"] == "project":
            project = path.parent if row["client"] == "claude" else path.parent.parent
        add(row["client"], row["scope"], path, project, row.get("state_dir"))
    for name in projects:
        project = Path(name).expanduser().resolve(strict=True)
        if not project.is_dir():
            raise ValueError("Choose a project directory")
        for client, relative in PROJECT_MCP.items():
            add(client, "project", project / relative, project)
    return rows.values()


def _dsh_registration(document):
    if document is None:
        return None
    if not isinstance(document, list):
        raise ValueError("Invalid DSH settings")
    matches = []
    for patch in document:
        for row in patch.get("insert", []):
            if not isinstance(row, dict):
                continue
            config = row.get("config", {})
            if row.get("id") in ("agent-chancery", SERVER) or (
                isinstance(config, dict) and config.get("serverName") == SERVER
            ):
                if row.get("name") != "@deepseek-ai/dsh-mcp-client" or config.get("serverName") != SERVER:
                    raise ValueError("Custom DSH registration")
                matches.append(config)
    if len(matches) > 1:
        raise ValueError("Duplicate DSH registrations")
    return matches[0] if matches else None


def _registration_entry(path, client):
    try:
        mode = path.lstat().st_mode
    except (FileNotFoundError, NotADirectoryError):
        return None
    if not stat.S_ISREG(mode):
        raise ValueError("The registration settings must be a regular file")
    contents = path.read_text(encoding="utf-8-sig")
    if client == "dsh":
        # The controller can also run with an older release's interpreter.
        from ruamel.yaml import YAML, YAMLError

        try:
            return _dsh_registration(YAML(typ="safe").load(contents))
        except YAMLError as exc:
            raise ValueError("Invalid DSH settings") from exc
    if client == "codex":
        return tomllib.loads(contents).get("mcp_servers", {}).get(SERVER)
    if not contents.strip():
        return None
    return json.loads(contents).get("mcpServers", {}).get(SERVER)


def _flag(args, name):
    value = None
    for index, token in enumerate(args):
        if token == name and index + 1 < len(args):
            value = args[index + 1]
        elif token.startswith(name + "="):
            value = token.split("=", 1)[1]
    return value


def _describe_registration(install, row, entry):
    if not isinstance(entry, dict):
        raise ValueError("Invalid Chancery entry")
    argv, command = entry.get("args"), entry.get("command")
    if (not isinstance(argv, list) or not all(isinstance(value, str) for value in argv)
            or not isinstance(command, str) or not command.isprintable()):
        raise ValueError("Invalid Chancery command")
    cwd = entry.get("cwd", row.get("project"))
    base = Path(cwd).expanduser() if isinstance(cwd, str) else None
    state = _flag(argv, "--state-dir")
    requested_generation = _flag(argv, "--state-generation")
    root = Path(state).expanduser() if state and state.isprintable() else None
    if root is not None and not root.is_absolute() and base is not None and base.is_absolute():
        root = base / root
    command_path = Path(command).expanduser()
    if not command_path.is_absolute() and base is not None and base.is_absolute() and "/" in command:
        command_path = base / command_path
    launch = "unverified"
    stable = stable_entry(install)
    if command_path.is_absolute():
        if command_path.is_relative_to(install / "current"):
            launch = "current_direct"
        elif command_path.parent.resolve() / command_path.name == stable:
            launch = "stable"
        elif command_path.resolve() != stable:
            launch = "fixed"
    transport = entry.get("type", entry.get("transport", "stdio"))
    enabled = entry.get("enabled") is not False
    configured = [command, argv, cwd if isinstance(cwd, str) else None, enabled, transport == "stdio"]
    row.update(
        status="observed" if enabled and transport == "stdio" else "disabled" if not enabled else "unverified",
        launch=launch, state_dir=str(root.resolve()) if root is not None and root.is_absolute() else None,
        entry_sha256=sha256(json.dumps(configured, ensure_ascii=False).encode()).hexdigest(),
    )
    if requested_generation is not None:
        row["state_generation"] = requested_generation
    if row["status"] == "unverified":
        row["reason"] = "registration_transport_unverified"


def observe_registrations(install, projects=(), *, recorded=(), known=()):
    """Read configured Chancery entries at known user/project addresses."""
    for row, saved in _addresses(projects, recorded, known):
        try:
            entry = _registration_entry(Path(row["location"]), row["client"])
            if entry is None:
                if saved is not None:
                    yield {**row, "state_dir": saved, "status": "missing"}, None
                continue
            _describe_registration(install, row, entry)
        except (OSError, ValueError, ImportError, AttributeError, TypeError, RuntimeError) as exc:
            reason = "dsh_yaml_unavailable" if isinstance(exc, ImportError) else "registration_unreadable"
            yield {**row, "state_dir": saved, "status": "unverified", "reason": reason}, None
        else:
            yield row, entry


def _replace_current(install, target):
    temporary = install / (".current-" + uuid4().hex)
    temporary.symlink_to(target)
    try:
        os.replace(temporary, install / "current")
        fd = os.open(install, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)


@contextmanager
def install_lock(install, *, exclusive=True):
    fd = os.open(install, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
        yield
    finally:
        os.close(fd)


def _file_identity(path):
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _release_identity(install, target):
    directory = install / target
    return [_file_identity(install)[:2], _file_identity(directory),
            _file_identity(directory / "bin/python"), _file_identity(directory / "bin/chancery")]


def _plan(install, version, projects):
    target = _target(install, version)
    inventory = _registration_inventory(install)
    recorded = inventory["registrations"]
    observations = [row for row, _ in observe_registrations(install, projects, recorded=recorded)]
    observed = {row["location"]: row for row in observations}
    affected = []
    for row in recorded:
        actual = observed.get(row["location"])
        if actual is None or actual["status"] in {"missing", "unverified"}:
            affected.append(row)
    for row in observations:
        if row["status"] != "disabled" and row.get("launch") in {"stable", "current_direct"}:
            affected.append({key: row[key] for key in REGISTRATION_FIELDS})
    plan = {
        "install_dir": str(install), "version": version, "projects": list(projects),
        "from": _read_current(install), "to": target, "inventory_status": inventory["status"],
        "affected_registrations": affected, "registrations": observations,
    }
    unverified = [row for row in observations if row["status"] == "unverified"]
    if unverified:
        plan.update(impact_status="unverified", affected_registrations=None,
                    identified_affected_registrations=affected, unverified_registrations=unverified)
    identity = json.dumps(_release_identity(install, target)).encode()
    plan["release_sha256"] = sha256(identity).hexdigest()
    snapshot = json.dumps(plan, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    return {**plan, "snapshot_sha256": sha256(snapshot).hexdigest()}


def plan_use(install_dir, version, *, projects=()):
    """Return a read-only JSON-serializable snapshot for release use or state migration."""
    install = Path(install_dir).expanduser().resolve(strict=True)
    projects = tuple(dict.fromkeys(str(Path(path).expanduser().resolve(strict=True)) for path in projects))
    with install_lock(install, exclusive=False):
        return _plan(install, version, projects)



@contextmanager
def confirm_plan(plan):
    """Keep a reviewed release and registration snapshot fixed during offline preparation."""
    install = Path(plan["install_dir"])
    with install_lock(install, exclusive=False):
        actual = _plan(install, plan["version"], tuple(plan["projects"]))
        if actual["snapshot_sha256"] != plan["snapshot_sha256"]:
            raise ValueError("Release or registrations changed since migration preflight")
        yield


def _impact_hint(scope):
    guidance = []
    if any(row["reason"] == "dsh_yaml_unavailable" for row in scope):
        guidance.append("The current interpreter lacks ruamel.yaml for DSH. Run a staged release with "
                        "ruamel.yaml directly via its bin/chancery release use <VERSION> --install-dir <INSTALL>.")
    if any(row["reason"] != "dsh_yaml_unavailable" for row in scope):
        guidance.append("Review the listed registration locations and check their format and read access.")
    return " ".join([*guidance, "Repeat the same --project options and use --dry-run."])


def apply_use(plan, *, approve_unverified=None):
    """Recheck the plan and any explicit approval under the installation lock."""
    install = Path(plan["install_dir"])
    with install_lock(install):
        if _plan(install, plan["version"], plan["projects"]) != plan:
            raise ValueError("The release plan changed. Review a fresh plan before switching.")
        scope = plan.get("unverified_registrations")
        if scope and approve_unverified != plan["snapshot_sha256"]:
            raise ValueError(
                f"Registration impact is unverified. {_impact_hint(scope)} "
                "To accept the listed unverified scope, pass --approve-unverified with the snapshot_sha256 "
                "from the reviewed dry-run."
            )
        if approve_unverified is not None and not scope:
            raise ValueError("The unverified approval no longer applies. Review a fresh dry-run.")
        changed = plan["from"] != plan["to"]
        if changed:
            _replace_current(install, plan["to"])
        current = _read_current(install)
        if current != plan["to"]:
            raise ValueError("The current pointer changed during the switch")
    receipt = {**plan, "current": current, "changed": changed}
    if scope:
        receipt["unverified_approval"] = {"snapshot_sha256": approve_unverified, "scope": scope}
    return receipt


@contextmanager
def confirm_use(receipt):
    """Hold current fixed while the caller verifies and opens a prepared root."""
    install = Path(receipt["install_dir"])
    with install_lock(install):
        target = _target(install, receipt["version"])
        current = _read_current(install)
        identity = sha256(json.dumps(_release_identity(install, target)).encode()).hexdigest()
        if current != receipt["current"] or current != target or identity != receipt["release_sha256"]:
            raise ValueError("The prepared release or pointer changed. Review the cutover before opening the root.")
        yield install


def _use(args):
    if not args.install_dir:
        raise ValueError("Run from the stable entry or give --install-dir")
    plan = plan_use(args.install_dir, args.version, projects=args.project)
    report = {key: plan[key] for key in ("from", "to", "inventory_status", "affected_registrations")}
    if plan["registrations"]:
        report["registrations"] = plan["registrations"]
    if scope := plan.get("unverified_registrations"):
        report.update(impact_status=plan["impact_status"], unverified_registrations=scope,
                      identified_affected_registrations=plan["identified_affected_registrations"],
                      snapshot_sha256=plan["snapshot_sha256"], next_step=_impact_hint(scope))
    if args.dry_run:
        print(json.dumps({**report, "dry_run": True}, ensure_ascii=False), flush=True)
    else:
        print(json.dumps({"release_preview": report}, ensure_ascii=False), file=sys.stderr, flush=True)
        receipt = apply_use(plan, approve_unverified=args.approve_unverified)
        if "unverified_approval" in receipt:
            report["unverified_approval"] = receipt["unverified_approval"]
        print(json.dumps({**report, "dry_run": False, "current": receipt["current"],
                          "snapshot_sha256": receipt["snapshot_sha256"]}, ensure_ascii=False), flush=True)


def _run(args):
    try:
        return _use(args)
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"chancery release: {exc}", file=sys.stderr)
        return 1


def register(subparsers):
    release = subparsers.add_parser("release", help="switch between staged Chancery versions")
    subcommands = release.add_subparsers(dest="release_command", required=True)
    use = subcommands.add_parser("use", help="list affected registrations and switch only current")
    use.add_argument("version")
    use.add_argument("--install-dir", default=os.environ.get("CHANCERY_INSTALL_DIR"))
    use.add_argument("--dry-run", action="store_true")
    use.add_argument("--project", action="append", default=[], help="include an existing project's registrations")
    use.add_argument("--approve-unverified", metavar="SNAPSHOT_SHA256",
                     help="approve the exact unverified scope listed in a reviewed dry-run")
    use.set_defaults(handler=_run)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="chancery")
    register(parser.add_subparsers(required=True))
    args = parser.parse_args()
    sys.exit(args.handler(args))
