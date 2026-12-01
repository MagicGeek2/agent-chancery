"""Native snapshots, byte positions, and normalized settlement units."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import subprocess
import tempfile
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path

from chancery.common import dumps
from chancery.state import StateError, _check_private, _open_private, _sync_dir


PROVIDERS = {"kimi-wire": "kimi", "dsh-v4": "dsh", "agy-acp": "agy",
             "codex-rollout": "codex", "claude-jsonl": "claude-code"}
PREFIX_BLOCK = 256 * 1024
CLAUDE_PARTS = {"uncached_input_tokens": "input_tokens", "cache_creation_input_tokens": "cache_creation_input_tokens",
                "cache_read_tokens": "cache_read_input_tokens", "output_tokens": "output_tokens"}


def canonical(value):
    return dumps(value, sort_keys=True)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def source_info(name, raw):
    return {"path": name, "bytes": len(raw), "sha256": sha(raw)}


def text(value):
    return isinstance(value, str) and bool(value)


def identity(value):
    return type(value) is int or text(value)


def count(value):
    return value if type(value) is int and value >= 0 else None


def as_dict(value):
    return value if isinstance(value, dict) else {}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def instant(value):
    if type(value) in (int, float):
        return datetime.fromtimestamp(value / 1000, UTC)
    if not text(value):
        raise ValueError("native timestamp is missing")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timestamp has no timezone")
    return parsed.astimezone(UTC)


def at_time(instant):
    return instant.isoformat(timespec="microseconds").replace("+00:00", "Z")


def utc(value):
    try:
        return at_time(instant(value))
    except (ValueError, OverflowError, OSError):
        return None


@dataclass(frozen=True)
class Problem:
    reason: str
    line: int | None = None
    state: str = "unknown"

    def describe(self, source):
        result = {"state": self.state, "source": source, "reason": self.reason}
        if self.line is not None:
            result.update(line=self.line, source_ref=f"{source}#line={self.line}")
        return result


@dataclass(frozen=True)
class Line:
    number: int
    offset: int
    raw: bytes
    value: dict

    @property
    def end(self):
        return self.offset + len(self.raw)

    def reference(self, source):
        return f"{source}#line={self.number}"

    def location(self):
        return {"line": self.number, "byte_offset": self.offset, "byte_length": len(self.raw)}


@dataclass(frozen=True)
class Unit:
    key: tuple
    model: str | None
    at: str | None
    time_basis: str
    raw_counts: dict
    parts: dict
    state: str
    lines: tuple[Line, ...]
    reasons: tuple[str, ...] = ()
    dimensions: dict = field(default_factory=dict)
    turn: int | str | None = None
    prompt: int | str | None = None


@dataclass
class Batch:
    kind: str
    scope: tuple
    source: str
    raw: bytes | RetainedPrefix
    units: list[Unit]
    through: int
    problems: list[Problem] = field(default_factory=list)
    project: str | None = None
    transport: dict | None = None

    def original(self):
        return {"source": self.source, "prefix_bytes": self.through, "prefix_sha256": prefix_digest(self.raw, self.through)}


def subtotal(values):
    known = [value for value in values if value is not None]
    return sum(known) if known else None


def sum_complete(values):
    values = tuple(values)
    return sum(values) if None not in values else None


def claude_parts(usage):
    parts = {key: count(usage.get(field)) for key, field in CLAUDE_PARTS.items()}
    parts["input_tokens"] = sum_complete(parts[key] for key in CLAUDE_PARTS if key != "output_tokens")
    parts["total_tokens"] = sum_complete(parts[key] for key in ("input_tokens", "output_tokens"))
    ttl = usage.get("cache_creation")
    for duration in ("5m", "1h"):
        parts[f"cache_write_{duration}_tokens"] = (
            count(ttl.get(f"ephemeral_{duration}_input_tokens")) if isinstance(ttl, dict) else
            0 if ttl is None and parts["cache_creation_input_tokens"] == 0 else None
        )
    return parts


def merge_mapping(old, new):
    joined, clashes = dict(old), []
    for key, value in new.items():
        original = old.get(key)
        if original is None:
            joined[key] = value
        elif isinstance(original, dict) and isinstance(value, dict):
            joined[key], nested = merge_mapping(original, value)
            clashes.extend(f"{key}.{field}" for field in nested)
        elif value is not None and canonical(original) != canonical(value):
            clashes.append(key)
    return joined, clashes


def merge_units(old, new, kind):
    parts, clashes = merge_mapping(old.parts, new.parts)
    raw, raw_clashes = merge_mapping(old.raw_counts, new.raw_counts)
    if old.model and new.model and old.model != new.model:
        clashes.append("model")
    if old.turn != new.turn or old.prompt != new.prompt:
        clashes.append("native turn or prompt")
    if kind == "claude-jsonl":
        # Copies may refer to the same message from another branch or at a later time.
        primary = min((old, new), key=lambda unit: unit.at or "~")
        parts = claude_parts(raw)
    else:
        primary = old
        if old.at and new.at and old.at != new.at:
            clashes.append("native time")
    lines = (*old.lines, *(line for line in new.lines if line not in old.lines))
    if clashes or raw_clashes or "conflict" in (old.state, new.state):
        reasons = (*old.reasons, *new.reasons)
        if clashes or raw_clashes:
            reasons += ("same settlement identity has conflicting fields: " + ", ".join(sorted(set(clashes + raw_clashes))),)
        return replace(old, at=primary.at, dimensions=primary.dimensions, lines=lines, state="conflict",
                       reasons=tuple(dict.fromkeys(reasons)))
    if kind == "claude-jsonl" and parts["total_tokens"] is not None or "settled" in (old.state, new.state):
        status, reasons = "settled", ()
    else:
        status = "observed" if "observed" in (old.state, new.state) else "partial"
        reasons = new.reasons or old.reasons
    return replace(primary, model=old.model or new.model, at=primary.at or new.at, raw_counts=raw,
                   parts=parts, state=status, reasons=reasons, lines=lines)


def _pairs(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate JSON object key")
    return result


def _constant(value):
    raise ValueError(f"invalid JSON constant {value}")


def load_json(raw):
    return json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)


def first_record(raw):
    end = raw.find(b"\n")
    return load_json(raw[:end]) if end >= 0 else None


def decode_rows(raw, *, offset=0, number=1, skip_invalid=False):
    """Decode line-aligned records and retain their original byte intervals."""
    result = []
    while offset < len(raw):
        newline = raw.find(b"\n", offset)
        if newline < 0:
            return result, Problem("snapshot ends inside a record; frontier unknown", number)
        body = raw[offset:newline + 1]
        try:
            value = load_json(body)
            if not isinstance(value, dict):
                raise ValueError("expected a JSON object")
        except (ValueError, UnicodeError):
            if not skip_invalid:
                return result, Problem("invalid native JSON record; frontier unknown", number, "failed")
        else:
            result.append(Line(number, offset, body, value))
        offset, number = newline + 1, number + 1
    return result, None


class MissingZstd(ValueError):
    pass


def decode_zstd(raw, *, allow_partial=False):
    try:
        proc = subprocess.run(["zstd", "-qdc"], input=raw, capture_output=True, timeout=30, check=False)
    except FileNotFoundError as exc:
        raise MissingZstd("zstd command is missing for the compressed native source") from exc
    except subprocess.TimeoutExpired as exc:
        raise ValueError("native zstd source could not be decoded in time") from exc
    if proc.returncode and not (allow_partial and proc.stdout):
        raise ValueError("native zstd copy cannot be decoded")
    return proc.stdout, proc.returncode == 0


def decoded(raw, name, *, allow_partial=False):
    if name.endswith(".gz"):
        return gzip.decompress(raw)
    if name.endswith((".zstd", ".zst")):
        return decode_zstd(raw, allow_partial=allow_partial)[0]
    return raw


def relative_path(root, name, *, base=None):
    """Resolve an output name or an input relative to its selected evidence directory."""
    if base is None:
        require(text(name) and not Path(name).is_absolute() and ".." not in Path(name).parts,
                "expected a path relative to the evidence root")
    else:
        require(text(name) and not Path(name).is_absolute(), "evidence reference must be a relative path")
    path = ((base or root) / name).resolve()
    require(path.is_relative_to(root), "evidence reference leaves the evidence root" if base else "path leaves the evidence root")
    return path


def validate_reference(ref, size, digest):
    if ref != evidence_path(digest) or type(size) is not int or size < 0:
        raise ValueError("invalid sealed usage evidence reference")


@contextmanager
def write_new(path, **options):
    """Publish fully written bytes without replacing an existing file."""
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".usage-", delete=False, **options) as staging:
        try:
            yield staging
            staging.flush()
            os.fsync(staging.fileno())
            os.link(staging.name, path)
        finally:
            os.unlink(staging.name)


def evidence_path(digest):
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("invalid usage evidence digest")
    return f"usage/evidence/{digest}.bin"


def read_evidence(store, ref, expected_bytes, digest):
    validate_reference(ref, expected_bytes, digest)
    path = store / ref
    if path.parent.resolve() != path.parent:
        raise ValueError("usage evidence path differs from its identity")
    try:
        with os.fdopen(_open_private(path, os.O_RDONLY), "rb") as stream:
            if os.fstat(stream.fileno()).st_size != expected_bytes:
                raise ValueError("stored usage evidence length differs from its identity")
            raw = stream.read(expected_bytes + 1)
    except StateError as exc:
        raise ValueError(str(exc)) from exc
    if len(raw) != expected_bytes or sha(raw) != digest:
        raise ValueError("stored usage evidence length or digest differs from its identity")
    return raw


def hash_range(raw, stop, start=0, digest=None):
    digest = hashlib.sha256() if digest is None else digest
    if isinstance(raw, bytes):
        digest.update(memoryview(raw)[start:stop])
    else:
        for _, block, first, last in raw.pieces(start, stop):
            digest.update(memoryview(block)[first:last])
    return digest


def prefix_digest(raw, stop):
    return hash_range(raw, stop).hexdigest()


def block_refs(frontier):
    blocks = frontier.get("blocks")
    if blocks is not None:
        length = frontier["bytes"]
        if type(length) is not int or length < 0 or len(blocks) != (length + PREFIX_BLOCK - 1) // PREFIX_BLOCK:
            raise ValueError("invalid usage prefix block directory")
        for offset, digest in enumerate(blocks):
            yield evidence_path(digest), min(PREFIX_BLOCK, length - offset * PREFIX_BLOCK), digest


class RetainedPrefix:
    """An immutable committed prefix with a separately captured append."""

    def __init__(self, store, frontier, tail=b""):
        self.store, self.tail, self.through = store, tail, frontier["bytes"]
        self.blocks, self.cached = tuple(block_refs(frontier)), (-1, b"")

    def __len__(self):
        return self.through + len(self.tail)

    def __getitem__(self, span):
        start, stop, _ = span.indices(len(self))
        return b"".join(block[first:last] for _, block, first, last in self.pieces(start, stop))

    def find(self, separator, start=0):
        for base, block, first, last in self.pieces(start, len(self)):
            found = block.find(separator, first, last)
            if found >= 0:
                return base + found
        return -1

    def pieces(self, start, stop):
        while start < min(stop, self.through):
            index = start // PREFIX_BLOCK
            if self.cached[0] != index:
                self.cached = index, read_evidence(self.store, *self.blocks[index])
            base, block = index * PREFIX_BLOCK, self.cached[1]
            yield base, block, start - base, stop - base
            start = base + len(block)
        if start < stop:
            yield self.through, self.tail, start - self.through, stop - self.through


def cleanup_usage_staging(store):
    """Remove abandoned evidence staging names with the maintenance lock held."""
    directory = store / "usage/evidence"
    if directory.resolve() != directory:
        raise ValueError("usage evidence directory must be inside the state generation")
    removed = []
    names = sorted(path for path in directory.glob(".usage-*") if re.fullmatch(r"\.usage-[a-z0-9_]{8}", path.name))
    for path in names:
        _check_private(path.lstat(), path)
        path.unlink()
        removed.append(path.relative_to(store).as_posix())
    if removed:
        _sync_dir(directory)
    return tuple(removed)


def token_text(value):
    if isinstance(value, str):
        return value
    if not isinstance(value, list) or any(not isinstance(block, dict) for block in value):
        return None
    blocks = [block.get("text") for block in value if block.get("type") == "text"]
    return "".join(blocks) if blocks and all(isinstance(part, str) for part in blocks) else None
