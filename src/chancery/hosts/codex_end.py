"""Persist one-time Stop and Interrupt evidence while the state DB is busy."""

from contextlib import contextmanager
import os
from uuid import uuid4

from chancery.common import dumps
from chancery.state import _flock_try, _sync_dir
from chancery.state.modeb_locks import check_private, open_private
from chancery.state.pending_host import DIRECTORY, read_boundary


@contextmanager
def record(state, thread, context, boundary):
    directory = state.store / DIRECTORY
    check_private(directory.lstat(), directory, directory=True)
    nonce = uuid4().hex
    draft, path = directory / f"writing-{nonce}.json", directory / f"{nonce}.json"
    document = {**boundary, "v": 1, "nonce": nonce, "root_id": state.generation.root_id,
                "install_epoch": state.generation.install_epoch, "thread": thread, "context": context}
    raw = dumps(document).encode("utf-8")
    try:
        with os.fdopen(open_private(draft, os.O_WRONLY | os.O_CREAT | os.O_EXCL), "wb") as stream:
            if not _flock_try(stream.fileno()):
                raise RuntimeError("Could not lease new Codex boundary evidence")
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(draft, path)
            _sync_dir(directory)
            yield path
    finally:
        if draft.exists():
            forget(draft)
        state.changes.publish(host_only=True)


def forget(path):
    path.unlink(missing_ok=True)
    _sync_dir(path.parent)


def pending(state, *, leased=None):
    directory = state.store / DIRECTORY
    check_private(directory.lstat(), directory, directory=True)
    for path in sorted(directory.iterdir()):
        try:
            fd = open_private(path, os.O_RDONLY)
        except FileNotFoundError:
            continue
        with os.fdopen(fd, "rb") as stream:
            if not _flock_try(fd):
                if leased is not None:
                    leased.append(path)
                continue
            try:
                if not os.path.samestat(os.fstat(fd), path.lstat()):
                    continue
            except FileNotFoundError:
                continue
            saved = read_boundary(stream, path.name, state.generation)
            if saved is not None:
                yield path, saved
            else:
                forget(path)
