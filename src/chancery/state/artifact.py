"""Read text pages through a file descriptor anchored to the bound workspace."""

import codecs
from collections import deque
from contextlib import contextmanager
import errno
from hashlib import sha256
import os
from pathlib import Path
import stat

from chancery.common import ToolError


_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE_FLAGS = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW
_READ_SIZE = 64 * 1024
_KIMI_LIMIT = 8 * 1024 * 1024


def _identity(info):
    return info.st_dev, info.st_ino, stat.S_IFMT(info.st_mode)


def _version(info):
    return _identity(info), info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _changed():
    return ToolError("snapshot_changed", "Artifact changed. Restart reading from offset 0.")


def _invalid_path():
    return ToolError("invalid_artifact", "Artifact must be a regular file within the task workspace.")


def _components(path):
    names = [name for name in path.split("/") if name]
    # An explicit trailing slash requires a directory, including on a link.
    if path.endswith("/"):
        names.append(".")
    return names


def _within_absolute_target(parts, root_parts):
    matched = 0
    for name in root_parts:
        while matched < len(parts) and parts[matched] == ".":
            matched += 1
        if matched == len(parts) or parts[matched] != name:
            raise _invalid_path()
        matched += 1
    return parts[matched:]


def _open_workspace(root):
    fd = os.open(root.anchor, _DIR_FLAGS)
    try:
        for component in root.parts[1:]:
            child = os.open(component, _DIR_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
        return fd
    except BaseException:
        os.close(fd)
        raise


@contextmanager
def _artifact_fd(root, components):
    directories = [_open_workspace(root)]
    trail = [_identity(os.fstat(directories[0]))]
    pending = deque(components)
    traversals = 0
    try:
        while pending:
            name = pending.popleft()
            directory = directories[-1]
            if name == ".":
                continue
            if name == "..":
                if len(directories) == 1:
                    raise _invalid_path()
                os.close(directories.pop())
                continue

            entry = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if stat.S_ISLNK(entry.st_mode):
                traversals += 1
                if traversals > 40:
                    raise _invalid_path()
                target = os.readlink(name, dir_fd=directory)
                if _version(os.stat(name, dir_fd=directory, follow_symlinks=False)) != _version(entry):
                    raise _changed()
                trail.append((_version(entry), target))
                parts = _components(target)
                if target.startswith("/"):
                    parts = _within_absolute_target(parts, root.parts[1:])
                    while len(directories) > 1:
                        os.close(directories.pop())
                pending.extendleft(reversed(parts))
                continue

            if pending:
                if not stat.S_ISDIR(entry.st_mode):
                    raise _invalid_path()
                child = os.open(name, _DIR_FLAGS, dir_fd=directory)
                directories.append(child)
                opened = _identity(os.fstat(child))
                if opened != _identity(entry):
                    raise _changed()
                trail.append(opened)
                continue

            if not stat.S_ISREG(entry.st_mode):
                raise _invalid_path()
            fd = os.open(name, _FILE_FLAGS, dir_fd=directory)
            try:
                info = os.fstat(fd)
                if _version(info) != _version(entry):
                    raise _changed()
                yield fd, info, trail
            finally:
                os.close(fd)
            return

        raise _invalid_path()
    finally:
        for fd in reversed(directories):
            os.close(fd)


def _verify_path(root, components, trail, version):
    try:
        with _artifact_fd(root, components) as (_, info, current_trail):
            if trail != current_trail or version != _version(info):
                raise _changed()
    except (OSError, ToolError) as exc:
        raise _changed() from exc


def _read_page(fd, size, offset, limit):
    digest = sha256()
    decoder = codecs.getincrementaldecoder("utf-8")()
    characters = 0
    page = []
    remaining = size
    while remaining:
        chunk = os.read(fd, min(remaining, _READ_SIZE))
        if not chunk:
            raise _changed()
        remaining -= len(chunk)
        digest.update(chunk)
        text = decoder.decode(chunk)
        if characters < offset + limit and characters + len(text) > offset:
            page.append(text[max(0, offset - characters):offset + limit - characters])
        characters += len(text)
    decoder.decode(b"", final=True)
    return "".join(page), characters, digest.hexdigest()


def read_artifact(workspace, relative_path, offset, limit, provider, *, snapshot_sha256=None):
    """Return code-point pagination metadata and the digest of the original bytes."""
    if not isinstance(relative_path, str) or not relative_path:
        raise ToolError("invalid_params", "relative_path must be a nonempty string.", field="relative_path")
    parts = _components(relative_path)
    if relative_path.startswith("/") or "\0" in relative_path or ".." in parts:
        raise _invalid_path()
    if type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 16000:
        raise ToolError("invalid_params", "Invalid artifact character range.")

    root = Path(os.path.abspath(workspace))
    try:
        with _artifact_fd(root, parts) as (fd, info, trail):
            version = _version(info)
            if provider == "kimi" and info.st_size > _KIMI_LIMIT:
                raise ToolError("invalid_artifact", "Artifact exceeds Kimi's 8 MiB text read limit.")
            _verify_path(root, parts, trail, version)
            try:
                text, characters, digest = _read_page(fd, info.st_size, offset, limit)
            except UnicodeDecodeError as exc:
                if _version(os.fstat(fd)) != version:
                    raise _changed() from exc
                _verify_path(root, parts, trail, version)
                raise ToolError("invalid_artifact", "Artifact is not UTF-8 text.") from exc
            _verify_path(root, parts, trail, version)
            if _version(os.fstat(fd)) != version:
                raise _changed()
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise _invalid_path() from exc
        raise ToolError("source_unavailable", "Artifact is missing or unreadable.") from exc

    if snapshot_sha256 is not None and snapshot_sha256 != digest:
        raise _changed()
    if offset > characters:
        raise ToolError("invalid_params", "Artifact offset is beyond the end of the file.", field="offset")
    next_offset = offset + len(text)
    return {
        "relative_path": relative_path, "bytes": info.st_size, "authorship": "not_inferred_from_file_existence",
        "text": text, "offset": offset, "next_offset": next_offset, "eof": next_offset == characters,
        "total_characters": characters, "snapshot_sha256": digest,
    }
