"""Read the turn context from an already bound app-server rollout."""

from contextlib import ExitStack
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


def _field(value):
    return value if isinstance(value, str) and value.strip() and value.isprintable() and not contains_credentials(value) else None


def _contexts(stream, thread_id: str, turn_id: str) -> list[TurnContext]:
    header = json.loads(stream.readline())
    if not isinstance(header, dict) or header.get("type") != "session_meta":
        return []
    session = header.get("payload")
    if not isinstance(session, dict) or session.get("id") != thread_id:
        return []
    target = json.dumps(turn_id).encode("ascii")
    contexts = []
    for number, raw in enumerate(stream, 2):
        if b'"turn_context"' not in raw or target not in raw:
            continue
        entry = json.loads(raw)
        if not isinstance(entry, dict) or entry.get("type") != "turn_context":
            continue
        data = entry.get("payload")
        if isinstance(data, dict) and data.get("turn_id") == turn_id:
            contexts.append(TurnContext(number, _field(data.get("model")), _field(data.get("effort")),
                                        observed_service_tier(data, "service_tier")))
    return contexts


def read_turn_contexts(home: str | None, path: str | None, thread_id: str, turn_id: str) -> list[TurnContext]:
    if not home or not path or not (relative := _relative_rollout(Path(home), Path(path), thread_id)):
        return []
    # The path is supplied by thread/read. Open only that path below the
    # initialized CodeX home, refusing symlinks within the session tree.
    directories = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        with ExitStack() as stack:
            parent = os.open(home, os.O_RDONLY | os.O_DIRECTORY)
            stack.callback(os.close, parent)
            for directory in relative.parts[:-1]:
                parent = os.open(directory, directories, dir_fd=parent)
                stack.callback(os.close, parent)
            handle = os.open(relative.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
            stack.callback(os.close, handle)
            if not stat.S_ISREG(os.fstat(handle).st_mode):
                return []
            with open(handle, "rb", closefd=False) as stream:
                return _contexts(stream, thread_id, turn_id)
    except (OSError, ValueError, RecursionError):
        return []
