"""Select durable Node entry points when planning registrations, never at dispatch."""

import os
from pathlib import Path
import re

from .routes import path_failure


SYSTEM_PATH = ("/usr/bin", "/bin", "/usr/sbin", "/sbin")
NODE_OPTIONS = {"codex_binary": "codex", "codex_queue_binary": "codex", "dsh_binary": "dsh"}


def _version_bin(directory):
    roots = {Path.home() / ".nvm"}
    if os.path.isabs(custom := os.environ.get("NVM_DIR", "")):
        roots.add(Path(custom))
    return (directory.name == "bin" and re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", directory.parent.name)
            and directory.parent.parent in {root / "versions/node" for root in roots})


def setup_program(name, program):
    """Keep custom commands. A versioned nvm launcher may already be gone."""
    if name not in {"codex", "dsh", "node"}:
        return program
    if program is not None:
        old = Path(program).expanduser()
        if old.name != name or not _version_bin(old.parent):
            return program
    stable = Path.home() / ".local/bin" / name
    # Check executability through the link, but persist the link itself.
    return str(stable) if path_failure(stable) is None else program


def refreshed_path(previous, planned, retired):
    """Refresh a generated interpreter path when the selected program moved."""
    if previous is None:
        return planned
    if previous == planned or not isinstance(previous, str):
        return previous
    before, after = previous.split(os.pathsep), planned.split(os.pathsep)
    if not set(SYSTEM_PATH).issubset(before):
        return previous
    # Even a stable npm link may have needed an nvm version for /usr/bin/env node.
    stable = Path.home() / ".local/bin"
    if (str(stable) in after and path_failure(stable / "node") is None
            and [str(stable) if _version_bin(Path(part)) else part for part in before] == after):
        return planned
    # A self-contained shell wrapper can retire an interpreter altogether.
    # Keep the original search order and leave customized paths alone.
    kept = [part for part in before if part not in retired]
    if len(kept) < len(before) and set(kept) == set(after):
        return os.pathsep.join(kept)
    return previous
