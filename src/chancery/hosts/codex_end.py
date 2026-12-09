"""Persist one-time Stop and Interrupt evidence while the state DB is busy."""

from contextlib import contextmanager, suppress
import json
import os
from uuid import uuid4

from chancery.common import dumps, fingerprint
from chancery.state import _flock_try, _open_private, _sync_dir
from chancery.state.modeb_locks import check_private, open_private
from chancery.state.modeb_store import ModeBState
from chancery.state.pending_host import DIRECTORY, read_boundary


def _prefix(state, thread, context):
    return "codex-end-" + fingerprint([state.state_root_id, thread, context]) + "-"


@contextmanager
def record(state, thread, context, boundary):
    if isinstance(state, ModeBState):
        with _record_modeb(state, thread, context, boundary) as path:
            yield path
        return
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
    if isinstance(state, ModeBState):
        yield from _pending_modeb(state, leased)
        return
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


@contextmanager
def _record_modeb(state, thread, context, boundary):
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


def _pending_modeb(state, leased):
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
