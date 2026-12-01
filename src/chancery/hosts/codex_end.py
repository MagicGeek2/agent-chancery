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


def pending(state, thread, context):
    for path in (state.root / "locks").glob(_prefix(state, thread, context) + "*"):
        try:
            file = _open_private(path, os.O_RDONLY)
        except FileNotFoundError:
            continue
        with os.fdopen(file, encoding="utf-8") as claim:
            if _flock_try(claim.fileno()):
                yield path, json.load(claim)
