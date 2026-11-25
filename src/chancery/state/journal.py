"""Append-only native records and the directory of committed gzip members."""

import base64
import binascii
from dataclasses import dataclass
import gzip
from hashlib import sha256
from itertools import groupby
import json
import os
import zlib

from . import StateError, _check_private, _check_task_id, _ensure_dir, _open_private, _sync_dir


class JournalCorrupt(RuntimeError):
    """A journal cannot extend its verified prefix."""


_TEXT_FIELDS = ("connection_id", "direction", "origin", "time_utc")
_ID_FIELDS = ("operation_id", "turn_id")


def _segment_path(task_id, segment):
    return f"native/{task_id}/{segment:08d}.jsonl.gz"


def validate_segment(task_id, file_rel):
    """Return a native reference's segment number after checking its task path."""
    _check_task_id(task_id)
    if isinstance(file_rel, str):
        prefix, _, name = file_rel.rpartition("/")
        number = name[:8]
        if (prefix == f"native/{task_id}" and name[8:] == ".jsonl.gz"
                and len(number) == 8 and number.isascii() and number.isdecimal()):
            return int(number)
    raise JournalCorrupt("Invalid native segment path")


def active_segment(head_json):
    try:
        head = json.loads(head_json)
    except (TypeError, ValueError) as exc:
        raise JournalCorrupt("Invalid active native segment metadata") from exc
    segment = head.get("native_segment", 0) if isinstance(head, dict) else None
    if type(segment) is not int or not 0 <= segment <= 99999999:
        raise JournalCorrupt("Invalid active native segment")
    return segment


def _validate_record(record, seq):
    if not isinstance(record, dict) or type(record.get("seq")) is not int or record["seq"] != seq:
        raise JournalCorrupt("Native record sequence is discontinuous")
    if any(not isinstance(record.get(key), str) or not record[key] for key in _TEXT_FIELDS):
        raise JournalCorrupt("Native record lacks connection or frame metadata")
    if any(key not in record or (record[key] is not None and not isinstance(record[key], str)) for key in _ID_FIELDS):
        raise JournalCorrupt("Native record lacks operation or turn metadata")
    if record["turn_id"] is not None and record["operation_id"] is None:
        raise JournalCorrupt("Native record binds a turn without an operation")


def _encode(records, first_seq):
    lines = []
    for seq, record in enumerate(records, first_seq):
        _validate_record(record, seq)
        raw = record["raw"]
        if raw is not None and not isinstance(raw, bytes):
            raise TypeError("Native record raw must be bytes or None")
        saved = {**record, "raw": None if raw is None else base64.b64encode(raw).decode("ascii")}
        lines.append(json.dumps(saved, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8"))
    return gzip.compress(b"\n".join(lines) + b"\n", compresslevel=1, mtime=0)


def _decode(data, first_seq):
    if not data or not data.endswith(b"\n"):
        raise JournalCorrupt("Incomplete native record JSONL")
    lines = data[:-1].split(b"\n")
    records = []
    for seq, line in enumerate(lines, first_seq):
        try:
            record = json.loads(line.decode("utf-8"))
            _validate_record(record, seq)
            raw = record["raw"]
            if raw is not None:
                if not isinstance(raw, str):
                    raise TypeError("Invalid base64")
                record["raw"] = base64.b64decode(raw, validate=True)
        except (ValueError, TypeError, KeyError, binascii.Error, RecursionError) as exc:
            raise JournalCorrupt("Invalid native record payload") from exc
        records.append(record)
    return records


def _append_bytes(fd, data):
    remaining = memoryview(data)
    while remaining:
        written = os.write(fd, remaining)
        if written == 0:
            raise OSError("Short journal write")
        remaining = remaining[written:]


def _inflate(decompressor, compressed):
    try:
        return decompressor.decompress(compressed)
    except zlib.error as exc:
        raise JournalCorrupt("Invalid native gzip member") from exc


def _read_tail_member(fd, offset):
    decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
    bodies = []
    digest = sha256()
    cursor = offset
    while not decompressor.eof:
        chunk = os.pread(fd, 4096, cursor)
        if not chunk:
            raise JournalCorrupt("Incomplete native gzip member")
        bodies.append(_inflate(decompressor, chunk))
        consumed = len(chunk) - len(decompressor.unused_data)
        digest.update(chunk[:consumed])
        cursor += consumed
    return b"".join(bodies), cursor - offset, digest.hexdigest()


def _range_digest(fd, start, stop):
    digest = sha256()
    while start < stop:
        chunk = os.pread(fd, min(65536, stop - start), start)
        if not chunk:
            raise JournalCorrupt("Native journal changed during recovery")
        digest.update(chunk)
        start += len(chunk)
    return digest.hexdigest()


@dataclass(frozen=True)
class Member:
    task_id: str
    first_seq: int
    file_rel: str
    byte_offset: int
    byte_length: int
    sha256: str
    record_count: int

    def install(self, db):
        db.execute(
            """INSERT INTO native_member
               (task_id, first_seq, file_rel, byte_offset, byte_length, sha256, record_count)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (
                self.task_id, self.first_seq, self.file_rel, self.byte_offset,
                self.byte_length, self.sha256, self.record_count,
            ),
        )

    def ref(self, record):
        seq = record["seq"]
        ordinal = seq - self.first_seq
        if not 0 <= ordinal < self.record_count:
            raise ValueError("Native record lies outside the member")
        return {
            "file_rel": self.file_rel,
            "seq": seq,
            "first_seq": self.first_seq,
            "member_ordinal": ordinal,
            "byte_offset": self.byte_offset,
            "byte_length": self.byte_length,
            "sha256": self.sha256,
            "record_count": self.record_count,
        }

    def _verify(self, fd):
        self.read_records(fd)

    def read_records(self, fd):
        compressed = os.pread(fd, self.byte_length, self.byte_offset)
        if len(compressed) != self.byte_length or sha256(compressed).hexdigest() != self.sha256:
            raise JournalCorrupt("Committed native member is missing or has a digest mismatch")
        decompressor = zlib.decompressobj(16 + zlib.MAX_WBITS)
        data = _inflate(decompressor, compressed)
        if not decompressor.eof or decompressor.unused_data:
            raise JournalCorrupt("Committed range is not exactly one gzip member")
        records = _decode(data, self.first_seq)
        if len(records) != self.record_count:
            raise JournalCorrupt("Committed native member has an incorrect record count")
        return records

    def _check_location(self, file_rel):
        if (self.file_rel != file_rel or type(self.first_seq) is not int or self.first_seq < 1
                or type(self.record_count) is not int or self.record_count < 1
                or type(self.byte_offset) is not int or self.byte_offset < 0
                or type(self.byte_length) is not int or self.byte_length < 1):
            raise JournalCorrupt("Invalid committed native member location")


class Journal:
    """Use under the owning task lock. Only the projector commits its directory."""

    def __init__(self, state, task_id):
        _check_task_id(task_id)
        self.state = state
        self.task_id = task_id
        self._select_segment(0)
        self._position = None

    def _select_segment(self, segment):
        self.file_rel = _segment_path(self.task_id, segment)
        self.path = self.state.store / self.file_rel

    def _latest_position(self):
        with self.state.read() as db:
            head = db.execute("SELECT head_json FROM task WHERE task_id=?", (self.task_id,)).fetchone()
            if head is None:
                raise JournalCorrupt("Missing native journal task")
            segment = active_segment(head[0])
            row = db.execute(
                "SELECT * FROM native_member WHERE task_id = ? ORDER BY first_seq DESC LIMIT 1",
                (self.task_id,),
            ).fetchone()
        self._select_segment(segment)
        if row is None:
            return 1, 0
        member = Member(**row)
        number = validate_segment(self.task_id, member.file_rel)
        member._check_location(member.file_rel)
        if number > segment:
            raise JournalCorrupt("Committed native segment is ahead of its active segment")
        offset = member.byte_offset + member.byte_length if number == segment else 0
        return member.first_seq + member.record_count, offset

    def append(self, records):
        if not records:
            raise ValueError("A native member must contain records")
        first_seq, offset = self._position or self._latest_position()
        compressed = _encode(records, first_seq)
        if offset == 0:
            _ensure_dir(self.path.parent.parent)
            _ensure_dir(self.path.parent)
        flags = os.O_RDWR | os.O_APPEND
        if offset == 0:
            flags |= os.O_CREAT
        try:
            fd = _open_private(self.path, flags)
        except FileNotFoundError as exc:
            raise JournalCorrupt("Missing committed native journal") from exc
        try:
            if os.fstat(fd).st_size != offset:
                raise JournalCorrupt("Native journal length differs from its known prefix; recover before appending")
            _append_bytes(fd, compressed)
            if os.pread(fd, len(compressed), offset) != compressed:
                raise JournalCorrupt("Appended native member failed readback")
            os.fsync(fd)
            if offset == 0:
                _sync_dir(self.path.parent)
        finally:
            os.close(fd)
        member = Member(self.task_id, first_seq, self.file_rel, offset, len(compressed),
                        sha256(compressed).hexdigest(), len(records))
        self._position = first_seq + len(records), offset + len(compressed)
        return member

    def _truncate_bad_tail(self, fd, size, offset, through_seq, record_truncate, pending):
        info = os.fstat(fd)
        position = {
            "file_rel": self.file_rel, "byte_offset": offset, "through_seq": through_seq,
            "device": info.st_dev, "inode": info.st_ino, "reason": "unfinished_native_member",
        }
        if pending is None:
            if record_truncate is None:
                raise JournalCorrupt("Native tail truncation needs a durable recovery plan")
            pending = {
                **position, "original_bytes": size,
                "prefix_sha256": _range_digest(fd, 0, offset),
                "tail_sha256": _range_digest(fd, offset, size),
            }
            record_truncate(pending.copy())

        original_bytes = pending.get("original_bytes") if isinstance(pending, dict) else None
        if (type(original_bytes) is not int or original_bytes <= offset
                or any(type(pending.get(key)) is not type(value) or pending[key] != value
                       for key, value in position.items())
                or size not in (offset, original_bytes)):
            raise JournalCorrupt("Native tail truncation plan disagrees with the journal frontier")
        try:
            current = self.path.lstat()
        except FileNotFoundError as exc:
            raise JournalCorrupt("Native journal disappeared before tail truncation") from exc
        if (not os.path.samestat(info, current) or current.st_size != size
                or _range_digest(fd, 0, offset) != pending.get("prefix_sha256")):
            raise JournalCorrupt("Native journal changed before tail truncation")
        if size != offset:
            if _range_digest(fd, offset, size) != pending.get("tail_sha256"):
                raise JournalCorrupt("Native tail changed before truncation")
            os.ftruncate(fd, offset)

    def recover(self, *, record_truncate=None, pending_truncate=None):
        """Replay intact members and truncate a bad tail only after recording its plan."""
        with self.state.read() as db:
            head = db.execute("SELECT head_json FROM task WHERE task_id=?", (self.task_id,)).fetchone()
            if head is None:
                raise JournalCorrupt("Missing native journal task")
            segment = active_segment(head[0])
            rows = db.execute(
                "SELECT * FROM native_member WHERE task_id = ? ORDER BY first_seq",
                (self.task_id,),
            ).fetchall()

        self._select_segment(segment)
        next_seq = 1
        active = []
        for number, file_rel, members in committed_segments(self.task_id, rows, segment):
            if number == segment:
                active = members
                break
            try:
                fd = _open_segment(self.state.store / file_rel, os.O_RDONLY)
            except FileNotFoundError as exc:
                raise JournalCorrupt("Missing sealed native journal") from exc
            try:
                next_seq, _ = verify_members(fd, members, file_rel, next_seq, exact=True)
            finally:
                os.close(fd)
        try:
            fd = _open_segment(self.path, os.O_RDWR)
        except FileNotFoundError as exc:
            if active or pending_truncate is not None:
                raise JournalCorrupt("Missing committed native journal") from exc
            self._position = (next_seq, 0)
            return [], False

        recovered = []
        bad_tail = pending_truncate is not None
        try:
            size = os.fstat(fd).st_size
            next_seq, offset = verify_members(fd, active, self.file_rel, next_seq, exact=False)

            while offset < size:
                try:
                    data, length, digest = _read_tail_member(fd, offset)
                    records = _decode(data, next_seq)
                except JournalCorrupt:
                    bad_tail = True
                    break
                member = Member(self.task_id, next_seq, self.file_rel, offset, length, digest, len(records))
                recovered.append((member, records))
                next_seq += len(records)
                offset += length
            if bad_tail:
                self._truncate_bad_tail(fd, size, offset, next_seq - 1, record_truncate, pending_truncate)
            if bad_tail or recovered:
                # A complete member from a crashed writer might never have
                # reached fsync. Make it durable before publishing the replay.
                os.fsync(fd)
                if bad_tail and os.fstat(fd).st_size != offset:
                    raise JournalCorrupt("Native tail truncation failed readback")
                _sync_dir(self.path.parent)
        finally:
            os.close(fd)
        self._position = next_seq, offset
        return recovered, bad_tail


def _open_segment(path, flags):
    _check_private(path.parent.parent.lstat(), path.parent.parent, directory=True)
    _check_private(path.parent.lstat(), path.parent, directory=True)
    return _open_private(path, flags)


def projected_tail_matches(db, store, task):
    """Check the physical active tail against the caller's projected snapshot."""
    row = db.execute(
        "SELECT * FROM native_member WHERE task_id=? ORDER BY first_seq DESC LIMIT 1",
        (task["task_id"],),
    ).fetchone()
    if row is None:
        return False
    member = Member(**row)
    try:
        if validate_segment(task["task_id"], member.file_rel) != active_segment(task["head_json"]):
            return False
        member._check_location(member.file_rel)
        if member.first_seq + member.record_count - 1 != task["consumed_seq"]:
            return False
        fd = _open_segment(store / member.file_rel, os.O_RDONLY)
        try:
            return os.fstat(fd).st_size == member.byte_offset + member.byte_length
        finally:
            os.close(fd)
    except (OSError, StateError, JournalCorrupt):
        return False


def committed_segments(task_id, rows, active):
    groups = []
    previous = -1
    for file_rel, segment_rows in groupby(rows, key=lambda row: row["file_rel"]):
        number = validate_segment(task_id, file_rel)
        if not previous < number <= active:
            raise JournalCorrupt("Committed native segment directory is out of order")
        groups.append((number, file_rel, [Member(**row) for row in segment_rows]))
        previous = number
    return groups


def verify_members(fd, members, file_rel, next_seq, *, exact):
    offset = 0
    size = os.fstat(fd).st_size
    for member in members:
        member._check_location(file_rel)
        if member.first_seq != next_seq or member.byte_offset != offset:
            raise JournalCorrupt("Committed native member directory is discontinuous")
        if offset + member.byte_length > size:
            raise JournalCorrupt("Committed native member is truncated")
        member._verify(fd)
        next_seq += member.record_count
        offset += member.byte_length
    if exact and offset != size:
        raise JournalCorrupt("Unrecovered native journal tail")
    return next_seq, offset
