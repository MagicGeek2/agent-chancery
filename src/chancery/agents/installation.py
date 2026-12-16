"""Install the shared skill and the host's project hook definitions."""

from collections import Counter, defaultdict
from collections.abc import Mapping
from functools import cached_property
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import sys
import tomllib
from uuid import uuid4

from tomlkit.exceptions import TOMLKitError

from chancery.native.env import clean_child_env
from chancery.state import StateError
from chancery.state.archive import parse_json

from .project import (SERVER_NAME, ProjectError, ProjectPending, _read_file, _safe_path, atomic_write, target_path,
                      serve_settings, write_setup_backup)
from .routes import path_failure


SKILL_NAME = "agent-chancery"
REVIEW_SKILL_NAME = "chancery-review"
BUNDLED_SKILL = Path("resources/skills/agent-chancery")
SKILL_PATH = Path(".agents/skills/agent-chancery")
SKILL_DIRS = {"claude": Path(".claude/skills/agent-chancery"), "codex": SKILL_PATH}
HOOK_FILES = {"claude": ".claude/settings.json", "codex": ".codex/config.toml"}

# Exact inventories from the released tags. The v0.2.6 source installer also
# copied generate.py, which was intentionally absent from the wheel.
_LEGACY_SKILL_FILES = frozenset({
    "SKILL.md", "references", "references/operation-details.md",
    "references/permission-transport.md", "references/usage-reports.md",
})
_V026_WHEEL_FILES = _LEGACY_SKILL_FILES | {"references/orchestration.md"}
_LEGACY_SKILL_DIGESTS = {
    _LEGACY_SKILL_FILES: {
        "f67ac50aec24ec4763bf9e20548a0c45a42193c7056119f5c21da03ba9a4c363",  # v0.2.4
        "036830a881b49cd9f3647d835842d16ed6219bff67d815cdb594279b7dd4c3de",  # v0.2.5
    },
    _V026_WHEEL_FILES: {"0d1d6776558f0dc6afc6dba438f36819ca0d1f119d39e60bab552e2da4fb5db8"},
    _V026_WHEEL_FILES | {"generate.py"}: {"5a04f1dd296277db1266cba834b009b51786559c6f0c9b7343535d3203e951e3"},
}


def managed_skill(install, name=SKILL_NAME):
    return install / "current/share/skills" / name


def external_skill(path, install):
    if not path.is_symlink():
        return None
    try:
        target = path.resolve()
        install_resolved = install.resolve() if install is not None else None
    except (OSError, RuntimeError):
        return {"status": "external_managed", "path": str(path), "target": os.readlink(path)}
    if install_resolved is not None and target.is_relative_to(install_resolved):
        return None
    return {"status": "external_managed", "path": str(path), "target": str(target)}


COPY_MANIFEST = ".chancery-manifest.json"


def skill_copy_files(source):
    """Build a self-contained Markdown tree and its reproducible checksum manifest."""
    files = _skill_files(source)
    if files is None:
        raise ProjectError("Expected a bundled skill with regular files only")
    contents = {name: (source / name).read_bytes() for name, size in files.items()
                if size is not None and name.endswith(".md")}
    hashes = {name: sha256(data).hexdigest() for name, data in contents.items()}
    contents[COPY_MANIFEST] = (json.dumps(hashes, sort_keys=True) + "\n").encode()
    return contents


def verified_skill_copy(path):
    files = _skill_files(path)
    if not files or files.get(COPY_MANIFEST) is None:
        return None
    contents = skill_copy_files(path)
    if ({name for name, size in files.items() if size is not None} != contents.keys()
            or (path / COPY_MANIFEST).read_bytes() != contents[COPY_MANIFEST]):
        return None
    return contents


def link_target(path):
    if path.is_symlink():
        return os.readlink(path)
    if path.exists():
        raise ProjectPending("A same-name skill already exists as a file or directory")
    return None


def write_skill_link(path, target, *, expected):
    if link_target(path) != expected:
        raise ProjectError("The skill changed after planning setup")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(".agent-chancery-" + uuid4().hex)
    try:
        temporary.symlink_to(target, target_is_directory=True)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def managed_project_skill(project, client, install):
    path = target_path(project, SKILL_DIRS[client])
    target = managed_skill(install)
    if not (target / "SKILL.md").is_file():
        raise ProjectError("The active release is missing the bundled Chancery skill")
    try:
        before = link_target(path)
    except ProjectPending as exc:
        raise ProjectPending("Back up the existing project skill and move it aside before linking the managed skill") from exc
    if before is not None and before != str(target):
        raise ProjectPending("Review the fixed project skill link before replacing it with the managed skill")
    return path, target, before


def install_skill(project, client, source_root):
    source_root = source_root.resolve()
    source = source_root / BUNDLED_SKILL
    if not (source / "SKILL.md").is_file():
        source = Path(sys.prefix) / "share/skills/agent-chancery"
    if not (source / "SKILL.md").is_file():
        raise ProjectError("The installation is missing the bundled Chancery skill")
    relative = SKILL_DIRS[client]
    destination = project / relative
    try:
        resolved = destination.resolve()
        if resolved != destination:
            if project == source_root and resolved == source and source.resolve() == source:
                return "bundled", []
            raise ProjectError("The project skill points elsewhere")
        target_path(project, relative)
        if destination.is_symlink():
            raise ProjectError("The project skill is a symbolic link")
        copies = []
        for original in sorted(source.rglob("*.md")):
            if original.is_file():
                target = target_path(project, relative / original.relative_to(source))
                copies.append((target, _read_file(target), original.read_bytes()))
    except (RuntimeError, OSError) as exc:
        raise ProjectPending(f"请将 {relative.as_posix()} 换成普通的项目目录，核对原内容后重跑 setup。") from exc
    changed = []
    for target, old, contents in copies:
        if old != contents:
            atomic_write(target, contents, expected=old)
            changed.append(target.relative_to(project).as_posix())
    return "installed", changed



@dataclass(frozen=True)
class SkillConflict:
    path: Path
    kind: str
    identity: tuple[int, ...]
    digest: str | None = None
    link: str | None = None

    @property
    def can_backup(self):
        return self.kind in {"managed_link", "release_copy"}

    def backup_unchanged(self, path):
        # A rename can change ctime. Inode, mode and the exact payload still
        # identify the original entry if an external editor touched the backup.
        if entry_identity(path)[:3] != self.identity[:3]:
            return False
        if self.link is not None:
            return os.readlink(path) == self.link
        files = _skill_files(path)
        return files is not None and _skill_digest(path, files) == self.digest

    def describe(self):
        return {"path": str(self.path), "kind": self.kind, "can_backup": self.can_backup,
                **({"sha256": self.digest} if self.digest else {})}


def entry_identity(path):
    info = path.lstat()
    return (info.st_mode, info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _git_tracking(path):
    if not any((parent / ".git").exists() for parent in path.parents):
        return None
    env = clean_child_env()
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
        env.pop(key, None)
    try:
        result = subprocess.run(["git", "-C", str(path.parent), "ls-files", "-z", "--", path.name],
                                env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=5, check=True)
    except (OSError, subprocess.SubprocessError):
        return "git_tracking_unverified"
    return "git_tracked" if result.stdout else None


def _skill_files(directory):
    """Inventory regular files only, with no followed symlinks or special files."""
    if directory.is_symlink() or not directory.is_dir():
        return None
    files = {}
    for path in sorted(directory.rglob("*")):
        info = path.lstat()
        name = path.relative_to(directory).as_posix()
        if stat.S_ISREG(info.st_mode):
            files[name] = info.st_size
        elif stat.S_ISDIR(info.st_mode):
            files[name] = None
        else:
            return None
    return files if files.get("SKILL.md") is not None else None


def _skill_digest(directory, files):
    observed = [(name, sha256((directory / name).read_bytes()).hexdigest() if size is not None else None)
                for name, size in files.items()]
    return sha256(json.dumps(observed, ensure_ascii=False).encode()).hexdigest()


class SkillInventory:
    """Classify discovery entries against the managed installation's staged artifacts."""

    def __init__(self, install):
        self.install = install

    @cached_property
    def releases(self):
        parent = self.install / "releases"
        if parent.is_symlink() or not parent.is_dir():
            return {}
        known = defaultdict(list)
        for release in sorted(parent.iterdir()):
            if release.is_symlink() or path_failure(release / "bin/chancery"):
                continue
            for name in (SKILL_NAME, REVIEW_SKILL_NAME):
                skill = release / "share/skills" / name
                try:
                    if skill.resolve() == skill and (files := _skill_files(skill)) is not None:
                        known[name].append((files, _skill_digest(skill, files)))
                except OSError:
                    continue
        return known

    def _managed_link(self, path, link):
        name = path.name.removesuffix(".md")
        if name not in (SKILL_NAME, REVIEW_SKILL_NAME):
            return False
        target = Path(os.path.abspath(path.parent / link))
        relative = Path("share/skills") / name
        if name == REVIEW_SKILL_NAME and target == self.install / relative:
            return True  # The original review installer linked outside current.
        if target.parts[-3:] != relative.parts or len(target.parents) < 4:
            return False
        version = target.parents[2]
        if version.name == "current" and version.parent.resolve() == self.install:
            return True
        return version.parent.name == "releases" and version.parent.resolve() == self.install / "releases"

    def conflict(self, path):
        try:
            identity = entry_identity(path)
        except (FileNotFoundError, NotADirectoryError):
            return None
        if path.is_relative_to(self.install):
            return SkillConflict(path, "installation_artifact", identity)
        tracking = _git_tracking(path)
        if tracking:
            return SkillConflict(path, tracking, identity)
        mode = identity[0]
        if stat.S_ISLNK(mode):
            link = os.readlink(path)
            kind = "managed_link" if self._managed_link(path, link) else "custom_link"
            return SkillConflict(path, kind, identity, link=link)
        if stat.S_ISDIR(mode):
            files = _skill_files(path)
            if files and COPY_MANIFEST in files and verified_skill_copy(path):
                return SkillConflict(path, "verified_copy", identity, digest=_skill_digest(path, files))
            matches = {digest for known, digest in self.releases.get(path.name, ()) if known == files}
            if path.name == SKILL_NAME and files is not None:
                matches.update(_LEGACY_SKILL_DIGESTS.get(frozenset(files), ()))
            if matches and (digest := _skill_digest(path, files)) in matches:
                return SkillConflict(path, "release_copy", identity, digest=digest)
        return SkillConflict(path, "custom_content", identity)


def registration_preview(existing, desired, *, manage_path=False):
    """Show Chancery fields affected by setup, leaving other environment values private."""
    if existing:
        try:
            serve_settings(existing)
        except ProjectError as exc:
            return {"status": "needs_review", "reason": str(exc)}
        if existing.get("type", "stdio") != "stdio" or not isinstance(existing.get("env", {}), Mapping):
            return {"status": "needs_review", "reason": "The existing transport or environment is incompatible"}

    fields = []
    for key in ("command", "args", "type", "cwd", "startup_timeout_sec", "tool_timeout_sec",
                "supports_parallel_tool_calls"):
        if key not in desired or existing.get(key) == desired[key]:
            continue
        before = existing.get(key)
        if before is not None and (type(before) is not type(desired[key]) or key == "cwd" and not _safe_path(before)):
            before = "<需要核对>"
        fields.append({"field": key, "before": before, "after": desired[key]})

    previous_path = existing.get("env", {}).get("PATH")
    desired_path = desired.get("env", {}).get("PATH")
    if previous_path != desired_path and desired_path is not None and (previous_path is None or manage_path):
        old_path = previous_path if previous_path is None or isinstance(previous_path, str) else "<需要核对>"
        fields.append({"field": "env.PATH", "before": old_path, "after": desired_path})
    return {"status": "planned" if fields else "unchanged", "fields": fields}


def hook_definition(client, command, state_dir):
    if client == "claude":
        from chancery.hosts import claude

        settings = getattr(claude, "hook_settings", None)
        return settings(command, str(state_dir), service="agent_chancery") if settings else None

    argv = shlex.join([command, "hook", "codex", "--state-dir", str(state_dir)])
    return {"hooks": {
        event: [{"hooks": [{"type": "command", "command": argv, "timeout": timeout}]}]
        for event, timeout in CODEX_TIMEOUTS.items()
    }}


CLAUDE_HOOK_FILES = (HOOK_FILES["claude"], ".claude/settings.local.json")
CODEX_HOOK_FILES = (HOOK_FILES["codex"], ".codex/hooks.json")
PROJECT_HOOK_FILES = {"claude": CLAUDE_HOOK_FILES, "codex": CODEX_HOOK_FILES}
CODEX_TIMEOUTS = {"UserPromptSubmit": 5, "Stop": 5, "Interrupt": 2}
HOOK_MODES = {"claude": {"UserPromptSubmit": ("catchup",), "PreToolUse": ("identity",),
                         "PostToolUse": ("watch", "consume"), "Stop": ("watch",)},
              "codex": {event: ("codex",) for event in CODEX_TIMEOUTS}}
LEGACY_MATCHERS = {
    "watch": "^mcp__agent_chancery__(dispatch|followup|respond)$",
    "consume": "^mcp__agent_chancery__(status|wait|result)$",
}


def user_hook_files(client, home):
    return tuple(home / Path(file).name for file in PROJECT_HOOK_FILES[client]
                 if file != ".claude/settings.local.json")


@dataclass(frozen=True)
class _HookIdentity:
    mode: str
    legacy: bool = False
    reason: str = ""


def _options(argv, flag):
    values = [value for key, value in zip(argv, argv[1:]) if key == flag]
    values.extend(arg[len(flag) + 1:] for arg in argv if arg.startswith(flag + "="))
    return values


def _hook_identity(command, matcher, modes, project, root):
    """Find hooks for this service, event and root, including ones unsafe to rewrite."""
    if not isinstance(command, str):
        return None
    service_match = re.match(r"\^mcp__([\w-]+?)__", matcher) if isinstance(matcher, str) else None
    if service_match is not None and service_match[1] != SERVER_NAME:
        return None
    try:
        argv = shlex.split(command)
    except ValueError:
        if "--state-dir" in command:
            for mode in modes:
                if re.search(rf"\bhook\s+{mode}\b", command):
                    return _HookIdentity(mode, reason="旧 hook 命令无法解析，无法核对状态根。")
        return None

    for index, (subcommand, mode) in enumerate(zip(argv, argv[1:])):
        if subcommand == "hook" and mode in modes:
            break
    else:
        return None
    tail = argv[index + 2:]
    services = _options(tail, "--service")
    if services and SERVER_NAME not in services:
        return None
    roots = _options(tail, "--state-dir")
    if len(roots) != 1:
        return _HookIdentity(mode, reason="旧 hook 参数有改动，无法核对状态根。")
    state = roots[0]
    canonical = command == shlex.join(argv)
    if (not state or state.startswith(("<", "--")) or not state.isprintable()
            or (not canonical and any(char in state for char in "$`"))):
        return _HookIdentity(mode, reason="旧 hook 的状态根无法安全确认。")
    try:
        state_path = (project / Path(state).expanduser()).resolve()
        if isinstance(root, frozenset):
            if state_path not in root:
                return None
        elif root is not None and state_path != root:
            return None
    except (OSError, RuntimeError, ValueError):
        return _HookIdentity(mode, reason="旧 hook 的状态根无法解析。")

    # The generated Codex invocation identifies the service by its command
    # structure. Claude templates identify it in the matcher or --service.
    expected_tail = ["--state-dir", state]
    if services and mode != "codex":
        expected_tail += ["--service", SERVER_NAME]
    if (index != 1 or tail != expected_tail or not canonical
            or not _safe_path(argv[0]) or any(char in argv[0] for char in "$`")):
        return _HookIdentity(mode, reason="旧 hook 命令有改动，请核对后再迁移。")
    if mode != "codex" and not services and service_match is None:
        return _HookIdentity(mode, reason="旧 hook 的服务归属无法确认。")
    return _HookIdentity(mode, legacy=not services and mode != "codex")


@dataclass(frozen=True)
class _Edit:
    start: int
    end: int
    text: str


@dataclass
class HookChange:
    file: str
    old: bytes | None
    contents: bytes
    backup: dict
    removed: list
    added: list
    replaced: list


@dataclass(frozen=True)
class _Hook:
    file: str
    event: str
    group_index: int
    item_index: int
    group: dict
    item: dict
    identity: _HookIdentity

    @property
    def location(self):
        return f"/hooks/{self.event}/{self.group_index}/hooks/{self.item_index}"

    @property
    def slot(self):
        return self.event, self.identity.mode


def _pending(file, location, reason):
    return {"file": file, "location": location, "reason": reason}


def _space(source, offset):
    while offset < len(source) and source[offset] in " \t\r\n":
        offset += 1
    return offset


def _members(source, offset, *, mapping=False):
    """Locate the direct children of an already validated JSON object or array."""
    decoder = json.JSONDecoder()
    start = _space(source, offset + 1)
    key = 0
    while source[start] not in "]}":
        if mapping:
            key, end = decoder.raw_decode(source, start)
            start = _space(source, _space(source, end) + 1)
        _, end = decoder.raw_decode(source, start)
        yield key, (start, end)
        start = _space(source, end)
        if source[start] != ",":
            break
        start = _space(source, start + 1)
        if not mapping:
            key += 1


def _delete_members(spans, removed):
    # Each run consumes one adjacent separator while leaving the retained
    # JSON values exactly as they appeared in the original source.
    deleted = set(removed)
    edits = []
    for first in sorted(deleted):
        if first - 1 in deleted:
            continue
        last = first
        while last + 1 in deleted:
            last += 1
        if last + 1 < len(spans):
            start, end = spans[first][0], spans[last + 1][0]
        else:
            start = spans[first - 1][1] if first else spans[first][0]
            end = spans[last][1]
        edits.append(_Edit(start, end, ""))
    return edits


def _json(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False)


def _append_member(offset, spans, text, *, retained):
    point = spans[-1][1] if spans else offset + 1
    return _Edit(point, point, (", " if retained else "") + text)


def _change_json_hooks(file, old, document, removals, additions, replacements):
    source = old.decode("utf-8") if old is not None else ""
    edits = []
    if old is None:
        contents = {"hooks": additions}
        edits.append(_Edit(0, 0, json.dumps(contents, indent=2, ensure_ascii=True) + "\n"))
    else:
        start = _space(source, int(source.startswith("\ufeff")))
        fields = dict(_members(source, start, mapping=True))
        if "hooks" not in fields:
            edits.append(_append_member(start, list(fields.values()), '"hooks": ' + _json(additions), retained=bool(fields)))
        else:
            hooks_start = fields["hooks"][0]
            events = dict(_members(source, hooks_start, mapping=True))
            new_events = {event: groups for event, groups in additions.items() if event not in events}
            if new_events:
                text = _json(new_events)[1:-1]
                edits.append(_append_member(hooks_start, list(events.values()), text, retained=bool(events)))
            for event in document["hooks"]:
                removed_items = removals.get(event, {})
                replaced_items = replacements.get(event, {})
                new_groups = additions.get(event, [])
                if not removed_items and not replaced_items and not new_groups:
                    continue
                event_start = events[event][0]
                spans = list(dict(_members(source, event_start)).values())
                removed_groups = []
                for group_index in removed_items.keys() | replaced_items.keys():
                    removed = removed_items.get(group_index, [])
                    group = document["hooks"][event][group_index]
                    if len(removed) == len(group["hooks"]):
                        removed_groups.append(group_index)
                        continue
                    group_fields = dict(_members(source, spans[group_index][0], mapping=True))
                    item_spans = list(dict(_members(source, group_fields["hooks"][0])).values())
                    edits.extend(_delete_members(item_spans, removed))
                    for item, command in replaced_items.get(group_index, {}).items():
                        fields = dict(_members(source, item_spans[item][0], mapping=True))
                        edits.append(_Edit(*fields["command"], _json(command)))
                edits.extend(_delete_members(spans, removed_groups))
                if new_groups:
                    edits.append(_append_member(event_start, spans, _json(new_groups)[1:-1],
                                                retained=len(spans) > len(removed_groups)))

    # Undo spans capture only the text touched by the edits, including a
    # removed separator when needed for an exact restoration.
    pieces, undo = [], []
    cursor = offset = 0
    for edit in sorted(edits, key=lambda item: (item.start, item.end)):
        unchanged = source[cursor:edit.start]
        pieces.extend((unchanged, edit.text))
        offset += len(unchanged)
        undo.append({"offset": offset, "length": len(edit.text), "original": source[edit.start:edit.end]})
        offset += len(edit.text)
        cursor = edit.end
    pieces.append(source[cursor:])
    contents = "".join(pieces).encode("utf-8")
    return _hook_change(file, old, contents, undo, removals, additions, replacements)


def _hook_change(file, old, contents, undo, removals, additions, replacements):
    backup = {"file": file, "server": SERVER_NAME, "file_existed": old is not None,
              "updated_sha256": sha256(contents).hexdigest(), "undo_spans": undo}
    return HookChange(file, old, contents, backup, _locations(removals), [f"/hooks/{event}" for event in additions],
                      [location + "/command" for location in _locations(replacements)])


def _locations(by_event):
    return [f"/hooks/{event}/{group}/hooks/{item}"
            for event, groups in by_event.items() for group in sorted(groups) for item in sorted(groups[group])]


def _toml_undo(before, after, allowed=""):
    # Each TOML operation edits one field or array member. Refuse a change
    # whose render touches anything beyond that member and its separators.
    start = 0
    while start < min(len(before), len(after)) and before[start] == after[start]:
        start += 1
    old_end, new_end = len(before), len(after)
    while old_end > start and new_end > start and before[old_end - 1] == after[new_end - 1]:
        old_end -= 1
        new_end -= 1
    original = before[start:old_end]
    if original.strip(" \t\r\n,") not in allowed:
        raise ProjectError("不能无损备份将改动的 Codex hook，请先核对这些 hook 的配置。")
    return {"offset": start, "length": new_end - start, "original": original}


def _change_toml_hooks(file, old, removals, additions, replacements):
    import tomlkit
    from tomlkit.items import AoT, Array, InlineTable

    source = old.decode() if old is not None else ""
    document = tomlkit.parse(source)
    undo = []

    def save_edit(allowed=""):
        nonlocal source
        updated = document.as_string()
        if updated != source:
            undo.append(_toml_undo(source, updated, allowed))
            source = updated

    hooks = document.setdefault("hooks", tomlkit.table())
    for event, groups in replacements.items():
        for group, items in groups.items():
            for index, command in items.items():
                hook = hooks[event][group]["hooks"][index]
                previous = hook["command"].as_string()
                hook["command"] = command
                save_edit(previous)

    for event, groups in removals.items():
        for group in sorted(groups, reverse=True):
            target = hooks[event][group]
            handlers = target["hooks"]
            if len(groups[group]) == len(handlers):
                previous = target.as_string()
                if "#" in previous:
                    raise ProjectError("重复的 Codex hook 含注释，请先核对该项。")
                if isinstance(hooks[event], AoT):
                    previous = f"[[hooks.{event}]]\n{previous}"
                if isinstance(hooks[event], AoT) and len(hooks[event]) == 1:
                    del hooks[event]
                else:
                    del hooks[event][group]
                save_edit(previous)
                continue
            for index in sorted(groups[group], reverse=True):
                previous = handlers[index].as_string()
                if "#" in previous:
                    raise ProjectError("重复的 Codex hook 含注释，请先核对该项。")
                if isinstance(handlers, AoT):
                    previous = f"[[hooks.{event}.hooks]]\n{previous}"
                del handlers[index]
                save_edit(previous)

    for event, groups in additions.items():
        targets = hooks.setdefault(event, tomlkit.array() if isinstance(hooks, InlineTable) else tomlkit.aot())
        for group in groups:
            target = tomlkit.inline_table() if isinstance(targets, Array) else tomlkit.table()
            handlers = tomlkit.array()
            for entry in group["hooks"]:
                handler = tomlkit.inline_table()
                handler.update(entry)
                handlers.append(handler)
            target["hooks"] = handlers
            targets.append(target)
            save_edit()

    tomllib.loads(source)
    return _hook_change(file, old, source.encode(), undo, removals, additions, replacements)


def _scan_hook_file(path, file, client, project, root):
    old = _read_file(path)
    if old is None:
        return old, {}, [], []
    try:
        document = tomllib.loads(old.decode()) if path.suffix == ".toml" else parse_json(old.decode("utf-8-sig"))
    except (ValueError, StateError, RecursionError) as exc:
        raise ProjectError("无法解析 hook 设置文件。") from exc
    if not isinstance(document, dict) or not isinstance(document.get("hooks", {}), dict):
        raise ProjectError("设置文件的 hooks 不是对象。")
    matches, pending = [], []
    for event, modes in HOOK_MODES[client].items():
        groups = document.get("hooks", {}).get(event, [])
        if not isinstance(groups, list) or any(
            not isinstance(group, dict) or not isinstance(group.get("hooks"), list)
            or any(not isinstance(item, dict) for item in group["hooks"]) for group in groups
        ):
            pending.append(_pending(file, f"/hooks/{event}", "无法安全识别该事件的 hook 列表。"))
            continue
        for group_index, group in enumerate(groups):
            for item_index, item in enumerate(group["hooks"]):
                identity = _hook_identity(item.get("command"), group.get("matcher"), modes, project, root)
                if identity is not None:
                    matches.append(_Hook(file, event, group_index, item_index, group, item, identity))
    return old, document, matches, pending


def inspect_user_hooks(project, root, client, home):
    """Read only the host's user hook configuration. Return locations, never settings or commands."""
    counts, pending = Counter(), []
    for path in user_hook_files(client, home):
        file = str(path)
        try:
            _, _, matches, issues = _scan_hook_file(path, file, client, project, root)
        except (OSError, ValueError, ProjectError):
            pending.append(_pending(file, "/hooks", "无法安全盘点用户级 hook，触发数量未知，请在宿主里核对。"))
            continue
        pending.extend(issues)
        for hook in matches:
            counts[hook.slot] += 1
            reason = hook.identity.reason or "用户级同服务 hook，请由用户审阅并处理该项。"
            pending.append(_pending(file, hook.location, reason))
    return counts, pending


def _template_reason(client, hook, template):
    group, item = hook.group, hook.item
    if hook.identity.reason:
        return hook.identity.reason
    if template is None:
        return "此检出缺少该事件的新版 hook 定义。"
    requested, definition = template
    matcher = requested.get("matcher")
    expected = {**definition, "command": item["command"]}
    if hook.identity.legacy and hook.identity.mode in LEGACY_MATCHERS:
        matcher = LEGACY_MATCHERS[hook.identity.mode]
        if hook.identity.mode == "watch":
            expected["timeout"] = 3600
    if hook.slot == ("PreToolUse", "identity") and group.get("matcher") == f"^mcp__{SERVER_NAME}__.+$":
        # Earlier managed configurations used this matcher for identity only.
        matcher = group["matcher"]
    if (type(item.get("timeout")) is not int or item["timeout"] <= 0
            or item.get("asyncRewake") is not expected.get("asyncRewake")):
        return "旧 hook 的选项有改动。"
    if client == "codex":
        expected["timeout"] = item["timeout"]
    group_keys = {"hooks", "matcher"} if matcher is not None else {"hooks"}
    if set(group) != group_keys or group.get("matcher") != matcher or item != expected:
        return "旧 hook 的匹配器或选项有改动。"
    return ""


def _pick_existing(client, hooks, group, item):
    if client == "claude":
        return next((hook for hook in hooks if hook.item == item
                     and hook.group.get("matcher") == group.get("matcher")), None)
    if not hooks:
        return None
    return min(hooks, key=lambda hook: (hook.item["timeout"] == item["timeout"], hook.item["command"] != item["command"]))


def hook_templates(definition):
    return {(event, shlex.split(item["command"])[2]): (group, item)
            for event, groups in (definition["hooks"] if definition else {}).items()
            for group in groups for item in group["hooks"]}


def plan_hooks(project, root, client, home, definition, *, skip_user_hook_scan=False, files=None, destination=None):
    templates = hook_templates(definition)
    counts, pending = (Counter(), []) if skip_user_hook_scan else inspect_user_hooks(project, root, client, home)
    settings, existing = {}, defaultdict(list)
    for file in PROJECT_HOOK_FILES[client] if files is None else files:
        try:
            path = target_path(project, file)
            old, document, matches, issues = _scan_hook_file(path, file, client, project, root)
        except (OSError, ValueError, ProjectError):
            pending.append(_pending(file, "/hooks", "无法安全读取项目 hook 设置，请检查该路径后重跑 setup。"))
            continue
        settings[file] = old, document
        pending.extend(issues)
        for hook in matches:
            counts[hook.slot] += 1
            if reason := _template_reason(client, hook, templates.get(hook.slot)):
                pending.append(_pending(file, hook.location, reason))
            else:
                existing[hook.slot].append(hook)
    if pending or not definition:
        return [], pending, counts

    removals, replacements, additions = {}, {}, {}
    for slot, (group, item) in templates.items():
        event, _ = slot
        hooks = existing[slot]
        if client == "codex":
            custom = [hook for hook in hooks if hook.item["timeout"] != item["timeout"]]
            if len({hook.item["timeout"] for hook in custom}) > 1:
                pending.extend(_pending(hook.file, hook.location, "重复的 Codex hook 使用不同的自定义时限，请选择保留的时限。")
                               for hook in custom)
                continue
        keep = _pick_existing(client, hooks, group, item)
        if keep is None:
            additions.setdefault(event, []).append({**group, "hooks": [item]})
        elif keep.item["command"] != item["command"]:
            replacements.setdefault(keep.file, {}).setdefault(event, {}).setdefault(keep.group_index, {})[
                keep.item_index] = item["command"]
        for hook in hooks:
            if hook is not keep:
                removals.setdefault(hook.file, {}).setdefault(event, {}).setdefault(hook.group_index, []).append(
                    hook.item_index)
    if pending:
        return [], pending, counts

    changes = []
    # Remove old local hooks before adding their replacements to the shared
    # settings. A failed second write can be retried without leaving both active.
    for file, (old, document) in reversed(list(settings.items())):
        added = additions if file == (destination or HOOK_FILES[client]) else {}
        removed, replaced = removals.get(file, {}), replacements.get(file, {})
        if not (removed or added or replaced):
            continue
        try:
            if file.endswith(".toml"):
                change = _change_toml_hooks(file, old, removed, added, replaced)
            else:
                change = _change_json_hooks(file, old, document, removed, added, replaced)
        except (ValueError, ProjectError, TOMLKitError) as exc:
            reason = str(exc) if isinstance(exc, ProjectError) else "无法无损合并项目 hook。"
            return [], [_pending(file, "/hooks", reason)], counts
        changes.append(change)
    return changes, pending, counts


def plan_user_hooks(home, roots, client, definition):
    files = tuple(path.name for path in user_hook_files(client, home))
    destination = "hooks.json" if client == "codex" else "settings.json"
    return plan_hooks(home, frozenset(roots), client, home, definition,
                      skip_user_hook_scan=True, files=files, destination=destination)


def project_hook_candidates(project, roots, client):
    if client not in PROJECT_HOOK_FILES:
        return []
    candidates = []
    for file in PROJECT_HOOK_FILES[client]:
        try:
            path = target_path(project, file)
            _, _, matches, issues = _scan_hook_file(path, file, client, project, frozenset(roots))
        except (OSError, ValueError, ProjectError):
            candidates.append(_pending(file, "/hooks", "无法读取项目 hook，需在宿主中核对。"))
            continue
        candidates.extend(issues)
        candidates.extend(_pending(file, hook.location, "用户级和项目级 hook 可能同时触发。")
                          for hook in matches)
    return candidates


def install_hooks(project, root, changes, files_changed):
    for change in changes:
        try:
            backup = write_setup_backup(project, root, change.backup)
        except (OSError, ProjectError):
            return [_pending(change.file, "/hooks", "无法备份将改动的 hook 字段，已保留原设置。")]
        files_changed.append(backup.relative_to(project).as_posix())
    for change in changes:
        try:
            atomic_write(target_path(project, change.file), change.contents, expected=change.old)
        except (OSError, ProjectError):
            return [_pending(change.file, "/hooks", "项目设置有并发改动或无法写入，请核对后重跑 setup。")]
        files_changed.append(change.file)
    return []
