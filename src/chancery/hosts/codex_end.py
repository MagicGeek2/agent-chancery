"""Persist one-time Stop and Interrupt evidence while the state DB is busy."""

from contextlib import contextmanager, suppress
import json
import os
from uuid import uuid4

from chancery.common import dumps, fingerprint
from chancery.state import _flock_try, _open_private, _sync_dir


def _prefix(state, thread, context):
    return "codex-end-" + fingerprint([state.state_root_id, thread, context]) + "-"


@contextmanager
def record(state, thread, context, boundary):
    directory = state.root / "locks"
    nonce = uuid4().hex
    path = directory / (_prefix(state, thread, context) + nonce)
    temp = directory / (".codex-end-" + nonce)
    try:
        with os.fdopen(_open_private(temp, os.O_RDWR | os.O_CREAT | os.O_EXCL), "w", encoding="utf-8") as claim:
            if not _flock_try(claim.fileno()):
                raise RuntimeError("Cannot lease a new Codex end record")
            claim.write(dumps(boundary))
            claim.flush()
            os.fsync(claim.fileno())
            os.replace(temp, path)
            _sync_dir(directory)
            yield path
    finally:
        with suppress(FileNotFoundError):
            temp.unlink()
        state.changes.publish()


def matches(state, path, thread, context):
    return path.name.startswith(_prefix(state, thread, context))


def pending(state, *, leased=None):
    for path in (state.root / "locks").glob("codex-end-*"):
        try:
            file = _open_private(path, os.O_RDONLY)
        except (OSError, RuntimeError):
            continue
        with os.fdopen(file, encoding="utf-8") as claim:
            if _flock_try(claim.fileno()):
                try:
                    boundary = json.load(claim)
                except (OSError, ValueError):
                    continue
                if (isinstance(boundary, dict) and type(boundary.get("seq")) is int
                        and 0 < boundary["seq"] <= 2**63 - 1 and isinstance(boundary.get("turn_id"), str)
                        and (boundary.get("event") == "Interrupt" or boundary.get("event") == "Stop"
                             and type(boundary.get("stop_hook_active")) is bool)):
                    yield path, boundary
            elif leased is not None:
                leased.append(path)
