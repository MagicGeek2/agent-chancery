"""Read and edit only the Chancery entry in each caller's native settings."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from io import StringIO
import json
import os
from pathlib import Path
import re

import tomlkit
from tomlkit.exceptions import TOMLKitError

from chancery.state.archive import parse_json

from .project import ProjectError, ProjectPending, SERVER_NAME, _read_file


DSH_PLUGIN = "@deepseek-ai/dsh-mcp-client"


@dataclass(frozen=True)
class UserLocations:
    client: str
    mcp: Path
    skill: Path
    hook_root: Path | None = None
    overlay: Path | None = None
    legacy_skills: tuple[Path, ...] = ()


PROJECT_SKILL_ROOTS = {
    "claude": (".claude/skills", ".agents/skills"),
    "codex": (".agents/skills", ".codex/skills"),
    "kimi": (".kimi-code/skills", ".agents/skills"),
    "dsh": (".dsh/skills", ".agents/skills"),
    "agy": (".agents/skills",),
}


def user_locations(home, routes, *, profile):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", profile):
        raise ProjectError("Choose a DSH profile name, rather than a file or directory path")
    codex, claude, kimi, dsh = (Path(routes[client].home) for client in ("codex", "claude", "kimi", "dsh"))
    claude_config = (claude if os.environ.get("CLAUDE_CONFIG_DIR") else home) / ".claude.json"
    gemini = home / ".gemini/config"
    return {
        "codex": UserLocations("codex", codex / "config.toml", home / ".agents/skills/agent-chancery", codex,
                               legacy_skills=(codex / "skills/agent-chancery", home / ".codex/skills/agent-chancery")),
        "claude": UserLocations("claude", claude_config, claude / "skills/agent-chancery", claude),
        "kimi": UserLocations("kimi", kimi / "mcp.json", kimi / "skills/agent-chancery"),
        "dsh": UserLocations("dsh", dsh / "profiles" / profile / "cordis.patch.yml",
                             dsh / "skills/agent-chancery", overlay=dsh / "cordis.patch.yml"),
        "agy": UserLocations("agy", gemini / "mcp_config.json", gemini / "skills/agent-chancery"),
    }


@dataclass(frozen=True)
class ConfigEdit:
    path: Path
    before: bytes | None
    after: bytes
    fragments: list[dict] = field(default_factory=list)


class RegistrationFile:
    def __init__(self, client, path, *, source=None):
        self.client, self.path = client, path
        self.before = _read_file(path)
        contents = self.before if source is None else source
        try:
            self.document = self._parse(contents)
        except (ValueError, TypeError, RecursionError, TOMLKitError) as exc:
            raise ProjectError(f"Cannot parse the {client} MCP settings") from exc
        self.section = "mcp_servers" if client == "codex" else "mcpServers"
        self._validate()

    def _parse(self, contents):
        if self.client == "codex":
            return tomlkit.parse(contents or b"")
        if self.client == "dsh":
            from ruamel.yaml import YAML, YAMLError

            self.yaml = YAML(typ="rt")
            self.yaml.preserve_quotes = True
            try:
                document = self.yaml.load(contents or b"[]")
                return [] if document is None else document
            except YAMLError as exc:
                raise ProjectError("Cannot parse the DSH profile patch as YAML") from exc
        return parse_json(contents.decode("utf-8-sig")) if contents else {}

    def _validate(self):
        if self.client == "dsh":
            if not isinstance(self.document, list) or not all(isinstance(patch, Mapping) for patch in self.document):
                raise ProjectError("The DSH profile patch must be a list of patch objects")
        elif (not isinstance(self.document, Mapping)
              or not isinstance(self.document.get(self.section, {}), Mapping)):
            raise ProjectError("The MCP entries must be a mapping")

    def _dsh_row(self):
        rows = []
        for patch in self.document:
            inserted = patch.get("insert", [])
            if not isinstance(inserted, list):
                continue
            for row in inserted:
                if not isinstance(row, Mapping):
                    continue
                config = row.get("config")
                named = isinstance(config, Mapping) and config.get("serverName") == SERVER_NAME
                if row.get("id") in ("agent-chancery", SERVER_NAME) or named:
                    if not named or row.get("name") != DSH_PLUGIN:
                        raise ProjectPending("The existing DSH row uses a custom plugin or server name")
                    rows.append(row)
        if len(rows) > 1:
            raise ProjectPending("More than one DSH profile row declares agent_chancery")
        return rows[0] if rows else None

    def entry(self):
        if self.client == "dsh":
            row = self._dsh_row()
            return row["config"] if row else None
        entry = self.document.get(self.section, {}).get(SERVER_NAME)
        if entry is not None and not isinstance(entry, Mapping):
            raise ProjectError("The existing Chancery registration is not a mapping")
        return entry

    def _set(self, entry):
        if self.client == "dsh":
            row = self._dsh_row()
            if row is None:
                self.document.append({"insert": [{"id": "agent-chancery", "name": DSH_PLUGIN, "config": entry}]})
            else:
                row["config"].update(entry)
        else:
            table = self.document.setdefault(self.section, {})
            table.setdefault(SERVER_NAME, {}).update(entry)

    def edit(self, desired, changes):
        existing = self.entry()
        existing_args = existing or {}
        # Preserve env values and all settings outside the specific fields that
        # setup changes. Backups contain only the replaced Chancery fields.
        fields = []
        for row in changes:
            key = row["field"]
            if key == "env.PATH":
                old_path = existing_args.get("env", {})
                fields.append({"field": key, "existed": "PATH" in old_path, "value": old_path.get("PATH")})
            else:
                fields.append({"field": key, "existed": key in existing_args, "value": existing_args.get(key)})
        self._set(desired)
        if self.client == "codex":
            serialized = self.document.as_string()
        elif self.client == "dsh":
            output = StringIO()
            self.yaml.dump(self.document, output)
            serialized = output.getvalue()
        else:
            serialized = json.dumps(self.document, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
        backup = {
            "server": SERVER_NAME, "registration_existed": existing is not None,
            "file_existed": self.before is not None, "prior_fields": fields,
        }
        return ConfigEdit(self.path, self.before, serialized.encode(), [backup])
