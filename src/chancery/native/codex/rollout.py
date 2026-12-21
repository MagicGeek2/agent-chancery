"""Read the turn context from an already bound app-server rollout."""

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import stat
from uuid import UUID

from .progress import contains_credentials
from .settings import observed_service_tier


@dataclass(frozen=True)
class TurnContext:
    line: int
    model: str | None
    effort: str | None
    service_tier: str | None = None


def _relative_rollout(home: Path, path: Path, thread_id: str) -> Path | None:
    try:
        if str(UUID(thread_id)) != thread_id or not home.is_absolute() or not path.is_absolute():
            return None
        relative = path.relative_to(home)
    except ValueError:
        return None
    if not re.fullmatch(rf"rollout-\d{{4}}-\d{{2}}-\d{{2}}T\d{{2}}-\d{{2}}-\d{{2}}-{thread_id}\.jsonl", path.name):
        return None
    parts = relative.parts
    if (len(parts) == 5 and parts[0] == "sessions" and re.fullmatch(r"\d{4}/\d{2}/\d{2}", "/".join(parts[1:4]))
            or len(parts) == 2 and parts[0] == "archived_sessions"):
        return relative
    return None


def alternate_rollout(home: Path, relative: Path, thread_id: str) -> Path | None:
    """Only the exact other location of a validated rollout can follow an archive."""
    if _relative_rollout(home, home / relative, thread_id) != relative:
        return None
    if relative.parts[0] == "sessions":
        return Path("archived_sessions", relative.name)
    return Path("sessions", *relative.name[8:18].split("-"), relative.name)


def _field(value):
    return (value if isinstance(value, str) and 0 < len(value) <= 256 and value.strip() and value.isprintable()
            and not contains_credentials(value) else None)


def _header_matches(stream, thread_id):
    line = stream.readline(1 << 20)
    if not line.endswith(b"\n"):
        return False
    header = json.loads(line)
    session = header.get("payload") if isinstance(header, dict) and header.get("type") == "session_meta" else None
    return isinstance(session, dict) and session.get("id") == thread_id


def _contexts(stream, thread_id: str, turn_id: str, limit: int | None = None) -> list[TurnContext]:
    target = json.dumps(turn_id).encode("ascii")
    contexts = []
    for number, raw in enumerate(stream, 2):
        if b'"turn_context"' not in raw or target not in raw:
            continue
        entry = json.loads(raw)
        if not isinstance(entry, dict) or entry.get("type") != "turn_context":
            continue
        data = entry.get("payload")
        if (isinstance(data, dict) and data.get("turn_id") == turn_id
                and data.get("thread_id", thread_id) == thread_id):
            contexts.append(TurnContext(number, _field(data.get("model")), _field(data.get("effort")),
                                        observed_service_tier(data, "service_tier")))
            if limit is not None and len(contexts) >= limit:
                break
    return contexts


@contextmanager
def _open_rollout(home, relative):
    # The path is supplied by thread/read. Open only that path below the
    # initialized CodeX home, refusing symlinks within the session tree.
    directories = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    with ExitStack() as stack:
        parent = os.open(home, os.O_RDONLY | os.O_DIRECTORY)
        stack.callback(os.close, parent)
        for directory in relative.parts[:-1]:
            parent = os.open(directory, directories, dir_fd=parent)
            stack.callback(os.close, parent)
        handle = os.open(relative.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        stack.callback(os.close, handle)
        if not stat.S_ISREG(os.fstat(handle).st_mode):
            raise ValueError("Expected a regular Codex rollout")
        with open(handle, "rb", closefd=False) as stream:
            yield stream


def read_turn_contexts(home: str | None, path: str | None, thread_id: str, turn_id: str,
                       *, startup_probe=False) -> list[TurnContext]:
    if not home or not path or not (relative := _relative_rollout(Path(home), Path(path), thread_id)):
        return []
    try:
        with ExitStack() as stack:
            try:
                stream = stack.enter_context(_open_rollout(home, relative))
            except FileNotFoundError:
                other = alternate_rollout(Path(home), relative, thread_id)
                if not other:
                    return []
                stream = stack.enter_context(_open_rollout(home, other))
            if not _header_matches(stream, thread_id):
                return []
            if startup_probe:
                # Optional startup evidence is based on complete rows within a bounded prefix.
                prefix = stream.read(1 << 20).rsplit(b"\n", 1)
                if len(prefix) != 2:
                    return []
                return _contexts(prefix[0].splitlines(), thread_id, turn_id, limit=1)
            return _contexts(stream, thread_id, turn_id)
    except (OSError, ValueError, RecursionError):
        return []
