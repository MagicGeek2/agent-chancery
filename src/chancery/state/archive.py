"""Private, streamed state archives with an exact manifest and verified gzip footer."""

from contextlib import nullcontext
import base64
import gzip
from hashlib import sha256
import io
import json
import os
from pathlib import PurePosixPath
import tarfile
from uuid import uuid4

from . import DATABASE, LEGACY_SCHEMA_VERSION, SCHEMA_VERSION, StateError, _ensure_dir, _open_private, _sync_dir
from .journal import validate_segment


SCHEMA = "chancery-state-backup"
FORMAT_VERSION = 1
MANIFEST = "manifest.json"
BLOCK = b"\0" * tarfile.BLOCKSIZE
CHUNK = 1024 * 1024


def _hex(value, length=64):
    return (isinstance(value, str) and len(value) == length
            and all(character in "0123456789abcdef" for character in value))


def _relative_path(name):
    if not isinstance(name, str) or "\0" in name or "\\" in name:
        raise StateError("Invalid state archive path")
    path = PurePosixPath(name)
    if path.is_absolute() or path.as_posix() != name or any(part == ".." for part in path.parts):
        raise StateError("Invalid state archive path")
    return path.parts


def validate_path(name):
    parts = _relative_path(name)
    if name == DATABASE:
        return
    if len(parts) == 2 and parts[0] == "retirement":
        from .retirement import artifact_name

        if artifact_name(parts[1]):
            return
    if len(parts) == 3:
        top, key, basename = parts
        if top == "native":
            validate_segment(key, name)
            return
        if top == "permissions" and basename.endswith(".json") and _hex(basename[:-5]):
            return
        if top == "usage" and key == "evidence" and basename.endswith(".bin") and _hex(basename[:-4]):
            return
    raise StateError("Path lies outside the state archive layout")


def _items(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise StateError("Duplicate key in state maintenance JSON")
        result[key] = value
    return result


def parse_json(value):
    return json.loads(value, object_pairs_hook=_items)


def json_bytes(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def digest_stream(stream, size=None, output=None):
    digest = sha256()
    total = 0
    while size is None or total < size:
        size_to_read = CHUNK if size is None else min(CHUNK, size - total)
        chunk = stream.read(size_to_read)
        if not chunk:
            if size is not None:
                raise StateError("Truncated state archive member")
            break
        digest.update(chunk)
        total += len(chunk)
        if output is not None:
            output.write(chunk)
    return total, digest.hexdigest()


def file_facts(path):
    with os.fdopen(_open_private(path, os.O_RDONLY), "rb") as stream:
        return digest_stream(stream)


def archived_policy(manifest):
    if manifest["schema_version"] == LEGACY_SCHEMA_VERSION:
        return None
    from .policy_file import parse_policy

    policy = manifest.get("policy")
    if not isinstance(policy, dict) or not _hex(policy.get("sha256")) or not isinstance(policy.get("payload"), str):
        raise StateError("State backup is missing its policy")
    try:
        raw = base64.b64decode(policy["payload"], validate=True)
    except ValueError as exc:
        raise StateError("Invalid archived policy bytes") from exc
    if sha256(raw).hexdigest() != policy["sha256"]:
        raise StateError("Archived policy digest differs from its manifest")
    parse_policy(raw)
    return raw


def _manifest_files(value):
    if (not isinstance(value, dict) or value.get("schema") != SCHEMA
            or type(value.get("format_version")) is not int or value["format_version"] != FORMAT_VERSION
            or type(value.get("schema_version")) is not int
            or value["schema_version"] not in {LEGACY_SCHEMA_VERSION, SCHEMA_VERSION}
            or not isinstance(value.get("root_id"), str) or not value["root_id"]
            or type(value.get("install_epoch")) is not int or value["install_epoch"] < 1
            or not isinstance(value.get("files"), list)):
        raise StateError("Invalid state backup manifest")
    cut = value.get("cut")
    if (not isinstance(cut, dict)
            or any(type(cut.get(key)) is not int or cut[key] < 0 for key in ("task_seq", "published_call_seq"))
            or not isinstance(cut.get("created_at"), str) or not cut["created_at"]):
        raise StateError("Invalid state backup cut")
    files = {}
    for row in value["files"]:
        if not isinstance(row, dict) or set(row) != {"path", "bytes", "sha256"}:
            raise StateError("Invalid state archive member description")
        name = row["path"]
        validate_path(name)
        if name in files or type(row["bytes"]) is not int or row["bytes"] < 0 or not _hex(row["sha256"]):
            raise StateError("Invalid or duplicate state archive member description")
        files[name] = row["bytes"], row["sha256"]
    if DATABASE not in files:
        raise StateError("State backup is missing its database")
    archived_policy(value)
    return files


def _tar_members(stream):
    while True:
        header = stream.read(len(BLOCK))
        if header == BLOCK:
            if stream.read(len(BLOCK)) != BLOCK:
                raise StateError("State archive is missing its tar end records")
            # Tar termination comes before the gzip checksum. Read and verify all
            # remaining padding and the compressed footer, rejecting hidden members.
            padding = 0
            while chunk := stream.read(CHUNK):
                if chunk.strip(b"\0"):
                    raise StateError("Unexpected data after the state archive tar end")
                padding += len(chunk)
            if padding % len(BLOCK):
                raise StateError("Incomplete terminal padding in state archive")
            return
        if len(header) != len(BLOCK):
            raise StateError("Truncated state archive header")
        info = tarfile.TarInfo.frombuf(header, "utf-8", "strict")
        if info.type not in (tarfile.REGTYPE, tarfile.AREGTYPE) or info.size < 0 or info.linkname:
            raise StateError("State archive contains a non-regular member")
        yield info
        padding = -info.size % len(BLOCK)
        if stream.read(padding) != BLOCK[:padding]:
            raise StateError("Invalid state archive member padding")


def _materialize(root, name):
    target = root
    *directories, basename = _relative_path(name)
    for part in directories:
        target = target / part
        _ensure_dir(target)
    fd = _open_private(target / basename, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
    return os.fdopen(fd, "wb")


def _read_manifest(stream, members):
    first = next(members, None)
    if first is None or first.name != MANIFEST:
        raise StateError("State archive must start with manifest.json")
    with io.BytesIO() as manifest_bytes:
        digest_stream(stream, first.size, manifest_bytes)
        return parse_json(manifest_bytes.getvalue())


def archive_manifest(path):
    """Read declared sizes for preflight. Full verification still uses read_archive."""
    with os.fdopen(_open_private(path, os.O_RDONLY), "rb") as raw, gzip.GzipFile(fileobj=raw) as stream:
        manifest = _read_manifest(stream, _tar_members(stream))
        _manifest_files(manifest)
        return manifest


def read_archive(path, destination=None, *, expected_manifest=None):
    with os.fdopen(_open_private(path, os.O_RDONLY), "rb") as raw, gzip.GzipFile(fileobj=raw) as stream:
        members = _tar_members(stream)
        manifest = _read_manifest(stream, members)
        if expected_manifest is not None and manifest != expected_manifest:
            raise StateError("State backup changed between verification and extraction")
        expected = _manifest_files(manifest)
        for member in members:
            if member.name not in expected:
                raise StateError("Duplicate or unlisted member in state archive")
            declared = expected.pop(member.name)
            if member.size != declared[0]:
                raise StateError("State archive member size differs from its manifest")
            sink = nullcontext() if destination is None else _materialize(destination, member.name)
            with sink as output:
                if digest_stream(stream, member.size, output) != declared:
                    raise StateError("State archive digest differs from its manifest")
                if output is not None:
                    output.flush()
                    os.fsync(output.fileno())
        if expected:
            raise StateError("State archive is missing declared members")
        return manifest


def write_archive(store, directory, manifest):
    destination = directory / f"chancery-{uuid4().hex}.tar.gz"
    temporary = destination.with_suffix(".partial")
    try:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        with os.fdopen(_open_private(temporary, flags), "wb") as output:
            with tarfile.open(fileobj=output, mode="w:gz", format=tarfile.USTAR_FORMAT) as archive:
                raw = json_bytes(manifest)
                info = tarfile.TarInfo(MANIFEST)
                info.size, info.mode = len(raw), 0o600
                archive.addfile(info, io.BytesIO(raw))
                for row in manifest["files"]:
                    name = row["path"]
                    info = tarfile.TarInfo(name)
                    info.size, info.mode = row["bytes"], 0o600
                    with os.fdopen(_open_private(store / name, os.O_RDONLY), "rb") as source:
                        archive.addfile(info, source)
            output.flush()
            os.fsync(output.fileno())
        if read_archive(temporary) != manifest:
            raise StateError("State backup failed readback")
        os.rename(temporary, destination)
        _sync_dir(directory)
    finally:
        temporary.unlink(missing_ok=True)
    return destination
