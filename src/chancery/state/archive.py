"""Private, streamed state archives with an exact manifest and verified gzip footer."""

from contextlib import nullcontext
import base64
import gzip
from hashlib import sha256
import io
import json
import os
import re
import stat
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
    if isinstance(value, dict) and "generation_format" in value:
        return _modeb_manifest_files(value)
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
    if first is None or first.name != MANIFEST or first.size > 32 * CHUNK:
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
                for name, (size, _) in _manifest_files(manifest).items():
                    info = tarfile.TarInfo(name)
                    info.size, info.mode = size, 0o600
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


MODEB_ARCHIVE_VERSION = 2
MODEB_DB = f"store/{DATABASE}"
_ORDINARY_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")
_PROVIDERS = {"codex", "kimi", "dsh", "agy"}


def modeb_required_path(name):
    from .pending_host import DIRECTORY, pending_name

    parts = _relative_path(name)
    return (
        name in (MODEB_DB, "policy.toml")
        or (len(parts) == 4 and parts[:2] == ("store", "permissions")
            and _ORDINARY_ID.fullmatch(parts[2]) and parts[3].endswith(".json") and _hex(parts[3][:-5]))
        or (len(parts) == 3 and parts[:2] == ("store", DIRECTORY) and pending_name(parts[2]) is not None)
    )


def _modeb_manifest_files(value):
    from .modeb_schema import FORMAT, schema_digest, _uuid

    if (value.get("schema") != SCHEMA or value.get("archive_version") != MODEB_ARCHIVE_VERSION
            or value.get("generation_format") != FORMAT or value.get("schema_digest") != schema_digest()
            or not _uuid(value.get("root_id")) or not _uuid(value.get("state_root_id"))
            or value["root_id"] == value["state_root_id"]
            or type(value.get("install_epoch")) is not int or not 0 < value["install_epoch"] < 2**63
            or not isinstance(value.get("policy_revision"), str) or not value["policy_revision"]
            or not isinstance(value.get("orchestration_required"), list)
            or not isinstance(value.get("runtime_ephemeral"), list)
            or not isinstance(value.get("external_native"), list)):
        raise StateError("Invalid Mode B archive manifest")
    cut = value.get("cut")
    if (not isinstance(cut, dict) or set(cut) != {"task_max", "task_revision", "published_seq", "read_frontier"}
            or any(type(item) is not int or item < 0 for item in cut.values())):
        raise StateError("Invalid Mode B archive cut")
    files = {}
    for row in value["orchestration_required"]:
        if (not isinstance(row, dict) or set(row) != {"relative_path", "bytes", "sha256", "class"}
                or row["class"] != "orchestration_required" or not modeb_required_path(row["relative_path"])
                or row["relative_path"] in files or type(row["bytes"]) is not int or row["bytes"] < 0
                or not _hex(row["sha256"])):
            raise StateError("Invalid or duplicate Mode B archive member")
        files[row["relative_path"]] = row["bytes"], row["sha256"]
    if not {MODEB_DB, "policy.toml"} <= files.keys():
        raise StateError("Mode B archive requires its database and policy")
    seen = set()
    for row in value["external_native"]:
        ref = native_reference(row)
        key = tuple(ref.values())
        if (set(row) != ref.keys() | {"included", "availability"} or row["included"] is not False
                or row["availability"] not in NATIVE_AVAILABILITY or key in seen):
            raise StateError("Invalid or duplicate external native archive reference")
        seen.add(key)
    expected_runtime = modeb_runtime_exclusions()
    if value["runtime_ephemeral"] != expected_runtime:
        raise StateError("Invalid Mode B runtime exclusions")
    return files


def modeb_runtime_exclusions():
    return [{"relative_path": path, "class": "runtime_ephemeral", "included": False}
            for path in ("locks/", MODEB_DB + "-wal", MODEB_DB + "-shm", "unindexed_permission_snapshots")]


NATIVE_AVAILABILITY = {"verified", "unchecked", "missing", "short_read", "digest_mismatch", "access_denied"}


def native_reference(row):
    fields = ("provider", "root_alias", "relative_path", "byte_offset", "byte_length", "range_sha256")
    if (not isinstance(row, dict) or not set(fields) <= row.keys() or not isinstance(row["provider"], str) or row["provider"] not in _PROVIDERS
            or not isinstance(row["root_alias"], str) or not _ORDINARY_ID.fullmatch(row["root_alias"])
            or not _relative_path(row["relative_path"])
            or any(type(row[field]) is not int or not 0 <= row[field] < 2**63
                   for field in ("byte_offset", "byte_length"))
            or row["byte_offset"] + row["byte_length"] >= 2**63
            or not _hex(row["range_sha256"])):
        raise StateError("Invalid external native reference")
    return {key: row[key] for key in fields}


def _native_availability(reference, roots):
    alias = reference["root_alias"]
    if alias not in roots:
        return "unchecked"
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        fd = os.open(roots[alias], directory_flags)
        try:
            *parts, name = _relative_path(reference["relative_path"])
            for part in parts:
                child = os.open(part, directory_flags, dir_fd=fd)
                os.close(fd)
                fd = child
            raw = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
            try:
                info = os.fstat(raw)
                if not stat.S_ISREG(info.st_mode):
                    return "access_denied"
                offset, remaining = reference["byte_offset"], reference["byte_length"]
                if reference["provider"] == "dsh" and name.endswith((".zst", ".zstd")):
                    from chancery.state.transcript import SourceUnavailable
                    from chancery.usage.modeb import read_dsh_zstd_range

                    try:
                        _, decoded = read_dsh_zstd_range(raw, info.st_size, offset, remaining)
                    except SourceUnavailable as exc:
                        return "short_read" if exc.reason == "short_read" else "unchecked"
                    except ValueError:
                        return "digest_mismatch"
                    return "verified" if sha256(decoded).hexdigest() == reference["range_sha256"] else "digest_mismatch"
                if offset + remaining > info.st_size:
                    return "short_read"
                digest = sha256()
                while remaining:
                    chunk = os.pread(raw, min(CHUNK, remaining), offset)
                    if not chunk:
                        return "short_read"
                    digest.update(chunk)
                    offset += len(chunk)
                    remaining -= len(chunk)
                return "verified" if digest.hexdigest() == reference["range_sha256"] else "digest_mismatch"
            finally:
                os.close(raw)
        finally:
            os.close(fd)
    except FileNotFoundError:
        return "missing"
    except OSError:
        return "access_denied"


def modeb_external_status(references, roots):
    refs = [{**row, "included": False, "availability": _native_availability(row, roots)} for row in references]
    return {"status": ("degraded" if any(row["availability"] not in {"verified", "unchecked"} for row in refs)
                       else "unchecked" if any(row["availability"] == "unchecked" for row in refs)
                       else "verified" if refs else "no_native_source"),
            "references": refs}
