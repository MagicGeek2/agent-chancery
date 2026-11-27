"""Readiness, installation, and source evidence for the current server."""

from pathlib import Path
import shutil
import stat
import sys

from chancery import __version__
from chancery.agents import public_inventory, read_inventory, select_candidates
from chancery.agents.probe import codex_app_server_status
from chancery.agents.routes import kimi_home_diagnostic, resolve_codex_app_server, resolve_routes
from chancery.hosts import CLAUDE_CEILING_BYTES, CODEX_CEILING_BYTES
from chancery.native import provider_status

from .instructions import PROGRAM_FAILURES

SERVER_INFO = {"name": "agent-chancery", "version": __version__}


def _client_path(role, display_path):
    try:
        exists = stat.S_ISREG(Path(display_path).expanduser().stat().st_mode)
    except (FileNotFoundError, NotADirectoryError):
        exists = False
    except OSError:
        exists = None
    return {"role": role, "path": display_path, "exists": exists}


def client_installation():
    return {
        "clients": {
            "claude": [
                _client_path("user_or_local_mcp", "~/.claude.json"),
                _client_path("project_mcp", ".mcp.json"),
                _client_path("project_skill", ".claude/skills/agent-chancery/SKILL.md"),
                _client_path("user_skill", "~/.claude/skills/agent-chancery/SKILL.md"),
            ],
            "codex": [_client_path("project_skill", ".agents/skills/agent-chancery/SKILL.md")],
        },
        "scope": "Default locations relative to the MCP working directory and current user home.",
        "configuration_contents_read": False,
        "writes_performed": False,
        "boundary": "File existence cannot establish configuration, discovery, trust, or login. Custom paths were not probed.",
    }


class Info:
    def __init__(self, source, settings, tasks, audit, *, queues):
        self.source = source
        self.settings = settings
        self.tasks = tasks
        self.audit = audit
        self.queues = queues
        self.routes = settings.get("agent_routes") or resolve_routes(settings)
        self.programs = settings.get("agent_programs", {})

    def selection(self, caller):
        """Read the candidate snapshot for this connection's current routing."""
        return select_candidates(read_inventory(self.tasks.state), self.routes, caller.family,
                                 service_programs=self.programs)

    @staticmethod
    def _diagnostics(caller):
        diagnostics = []
        if caller.family == "unknown":
            diagnostics.append("Caller family is unknown. Set serve --caller-family; same-family candidates have not been filtered.")
        if message := kimi_home_diagnostic():
            diagnostics.append(message)
        return diagnostics

    def call(self, args, *, caller):
        section = args.get("section")
        provider = args.get("provider")
        if section == "calls":
            return self.audit.page(provider, args.get("cursor"), args.get("limit", 20))
        if section == "source":
            return {**self.source.evidence(), "server_info": SERVER_INFO, "version": __version__}
        if section == "agents":
            state = self.tasks.state
            report = public_inventory(read_inventory(state, include_success=True), self.routes, caller.family,
                                      state.state_root_id,
                                      service_programs=self.programs, codex_app_server=resolve_codex_app_server())
            if any(row.get("reason") in PROGRAM_FAILURES for row in report["entries"]):
                report["next_step"] = "Rerun chancery setup to refresh unavailable program paths."
            return {**report, "diagnostics": self._diagnostics(caller)}
        names = (provider,) if provider else ("kimi", "dsh", "codex")
        providers = {name: provider_status(name, self.settings, startup_observation=self.programs.get(name))
                     for name in names}
        if "codex" in providers:
            app_server = codex_app_server_status(state=self.tasks.state, route=self.routes["codex"])
            if app_server["mode"] == "cli":
                app_server["message"] = ("New Codex delegation threads will appear in the Codex App sidebar. "
                                         "Install codex-app-server to keep them out of the default sidebar.")
            providers["codex"]["app_server"] = app_server
        evidence_scope = "Installation only. Native evidence is required for login, model availability, and actual execution."
        if section == "installation":
            command = shutil.which("chancery")
            return {
                "providers": providers,
                "boundary": evidence_scope,
                "client_installation": client_installation(),
                "host_cli": {name: shutil.which(name) for name in ("codex", "claude")},
                "installation_command": {"command": command or sys.argv[0],
                                         "source": "PATH" if command else "running_command"},
            }

        concurrency = self.tasks.concurrency()
        source = self.source.evidence()
        codex = self.settings["codex_desktop_notify"]
        claude = self.settings["claude_hook_wake"]
        selection = self.selection(caller)
        diagnostics = self._diagnostics(caller)
        if selection and PROGRAM_FAILURES.intersection(selection["unavailable"].values()):
            diagnostics.append("A configured agent program is unavailable. Rerun chancery setup to refresh its path.")
        return {
            "connection_id": self.audit.connection_id,
            "server_version": __version__,
            "source_sha256": source["source_set_sha256"],
            "source_identity_complete": not source["untracked_loaded_modules"],
            "providers": providers,
            "state_root_id": self.tasks.state.state_root_id,
            "candidates": selection["candidates"] if selection else [],
            **({"agent_diagnostics": diagnostics} if diagnostics else {}),
            "concurrency": concurrency,
            "queues": self.queues(),
            "wait": {"tool": "wait", "default_seconds": 25, "maximum_seconds": 25,
                     "supports_mixed_tasks": True},
            "notifications": {
                "enabled": codex or claude,
                "codex_desktop": {"configured": codex, "enabled": codex, "ceiling_bytes": CODEX_CEILING_BYTES},
                "claude_hook": {"configured": claude, "enabled": claude, "ceiling_bytes": CLAUDE_CEILING_BYTES},
                "fallback": "wait",
            },
            "boundary": evidence_scope,
        }
