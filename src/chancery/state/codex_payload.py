"""Lossless storage of Codex history pages, independent of receipt identity."""

from dataclasses import dataclass
from hashlib import sha256
import json
import zlib

from chancery.common import dumps
from . import StateError


PAGE_METHOD = "thread/items/list"
CHUNK_BYTES = 64 * 1024
SHARD_BYTES = 256 * 1024
_PROBE_EVENTS = {"initialized", "thread_observed", "turn_bound", "native_start", "terminal", "answer"}
# Live notifications and usage frames remain inline for their typed selectors.
_PROBE_METHODS = {"initialize", "initialized", "thread/read", "thread/turns/list", PAGE_METHOD}
_HISTORY_EVENTS = {"history_page_consumed", "history_scan"}
_REFERENCE_FIELDS = ("native_record_ref", "request_ref", "scan_ref", "native_start_evidence")
_DICTIONARY = (
    b'"task_id","operation_id","turn_id","connection_id","owner_epoch","action_id","attempt_no",'
    b'"provider":"codex","kind":"native_record","evidence_kind":"native_event",'
    b'"source":"codex_app_server","event_id","sha256","byte_length","native_record_ref","request_ref","scan_ref",'
    b'"thread_id","native_turn_id","threadId","turnId","itemsView":"notLoaded","proof_version","page_index",'
    b'"direction":"in","direction":"out","receive_seq","method":"thread/items/list","method":"thread/turns/list",'
    b'"method":"initialize","method":"initialized","method":"thread/read","params","frame","result","nextCursor","data",'
    b'"initialization_ref","native_start_evidence","terminal_kind":"native_stop","stop_reason":"completed",'
    b'"prompt_terminal":true,"final":false,"state":"completed","native_final_answer_missing","thread_observed",'
)
_SCOPE = ("task_id", "operation_id", "turn_id", "connection_id", "owner_epoch", "action_id", "attempt_no")

DDL = """
CREATE TABLE codex_history_body (
  body_id INTEGER PRIMARY KEY, sha256 BLOB NOT NULL UNIQUE CHECK(length(sha256)=32),
  bytes INTEGER NOT NULL CHECK(bytes>0), codec INTEGER NOT NULL CHECK(codec IN (0,1)),
  encoded_sha256 BLOB NOT NULL CHECK(length(encoded_sha256)=32),
  encoded_bytes INTEGER NOT NULL CHECK(encoded_bytes>0),
  written_bytes INTEGER NOT NULL CHECK(written_bytes BETWEEN 0 AND encoded_bytes)
);
CREATE TABLE codex_history_chunk (
  body_id INTEGER NOT NULL REFERENCES codex_history_body(body_id),
  offset INTEGER NOT NULL CHECK(offset>=0 AND offset%65536=0),
  data BLOB NOT NULL CHECK(length(data) BETWEEN 1 AND 65536),
  PRIMARY KEY(body_id,offset)
) WITHOUT ROWID;
"""


@dataclass(frozen=True)
class HistoryBody:
    digest: bytes
    length: int
    codec: int
    encoded: bytes
    encoded_digest: bytes


@dataclass(frozen=True)
class HistoryPage:
    length: int
    digest: str
    prefix: bytes | None = None
    suffix: bytes | None = None
    body: HistoryBody | None = None
    packed: bytes | None = None
    codec: int = 1
    scan_start: int | None = None
    template: HistoryBody | None = None

    def storage(self, body_id, template_id=None):
        return (body_id, self.prefix, self.suffix, self.packed, self.codec, self.scan_start, template_id)

    def contents(self):
        return self.body, self.template


def _dictionary(scope):
    # These fields come from the immutable receipt index, never from a current
    # task projection whose native binding can change during recovery.
    return _DICTIONARY + b",".join(
        dumps({key: scope[key] if key in scope.keys() else None}).encode()[1:-1] for key in _SCOPE
    )


def _compress(value, dictionary):
    compressor = zlib.compressobj(1, wbits=-15, zdict=dictionary)
    return compressor.compress(value) + compressor.flush()


def _uncompress(value, dictionary, maximum):
    try:
        decoder = zlib.decompressobj(wbits=-15, zdict=dictionary)
        raw = decoder.decompress(value, maximum + 1)
        return raw if decoder.eof and not decoder.unused_data and len(raw) <= maximum else None
    except (OverflowError, zlib.error):
        return None


def _result(raw):
    if (not isinstance(raw, dict) or raw.get("method") != PAGE_METHOD or raw.get("direction") != "in"
            or "pending_frame_sha256" in raw or "pending_record_ref" in raw or not isinstance(raw.get("frame"), dict)):
        return None
    frame = raw["frame"]
    if "error" not in frame and isinstance(frame.get("result"), dict):
        return frame["result"]
    return None


def _encode_body(body):
    encoded = zlib.compress(body, 1)
    codec = int(len(encoded) < len(body))
    if not codec:
        encoded = body
    return HistoryBody(sha256(body).digest(), len(body), codec, encoded, sha256(encoded).digest())


def _split_body(payload, value, field, dictionary):
    try:
        body = dumps(value, sort_keys=True).encode("utf-8")
    except (ValueError, RecursionError):
        return None
    tag = field + body
    index = payload.find(tag)
    if index < 0 or payload.find(tag, index + len(tag)) >= 0:
        # Preserve noncanonical legacy JSON as opaque inline bytes.
        return None
    start = index + len(field)
    prefix, suffix = payload[:start], payload[start + len(body):]
    if len(prefix) + len(suffix) > SHARD_BYTES:
        return None
    content = _encode_body(body)
    shorter = _compress(prefix, dictionary)
    if len(shorter) < len(prefix):
        return HistoryPage(len(payload), sha256(payload).hexdigest(), shorter, suffix, content, codec=2)
    return HistoryPage(len(payload), sha256(payload).hexdigest(), prefix, suffix, content)


def record_ref(db, event_id):
    if type(event_id) is not int or not -(2**63) <= event_id < 2**63:
        return None
    row = db.execute("SELECT bytes,sha256 FROM codex_evidence WHERE event_id=?", (event_id,)).fetchone()
    return {"source": "codex_app_server", "event_id": event_id, "byte_length": row[0], "sha256": row[1]} if row else None


def _probe_template(kind, raw, scope, read_ref, payload, body, body_field):
    # Normalize the canonical envelope. The template retains the exact field
    # set and the per-occurrence values keep their JSON types. A result body
    # uses the same content address as a page from the original writer.
    template = dict(raw)
    scope_fields = [key for key in _SCOPE if key in raw and key in scope.keys()
                    and type(raw[key]) is type(scope[key]) and raw[key] == scope[key]]
    for key in scope_fields:
        del template[key]
    method = kind == "native_record"
    if method and isinstance(frame := raw.get("frame"), dict):
        template["frame"] = dict(frame)
    if kind == "native_start" and isinstance(start := raw.get("native_start_evidence"), dict):
        template["native_start_evidence"] = dict(start)
    slots, values = [], []

    def take(container, key, parent=None, *, reference=False):
        if key not in container:
            return None
        value = container[key]
        if reference:
            if read_ref is None or not isinstance(value, dict) or value != read_ref(value.get("event_id")):
                return None
            value = value["event_id"]
        del container[key]
        slots.append((parent, key, reference))
        values.append(value)
        return value

    take(template, "receive_seq")
    if method and isinstance(frame := template.get("frame"), dict):
        take(frame, "id", "frame")
        take(frame, "emittedAtMs", "frame")
    if isinstance(start := template.get("native_start_evidence"), dict):
        take(start, "native_record_ref", "native_start_evidence", reference=True)
    scan_start = None
    for key in _REFERENCE_FIELDS:
        ident = take(template, key, reference=True)
        if key == "scan_ref" and kind == "history_page_consumed":
            scan_start = ident
            if scan_start is None:
                return None
    body_location = None
    if body is not None:
        parent = "frame" if method else None
        container = template if parent is None else template[parent]
        del container[body_field]
        body_location = (parent, body_field)
    arguments = dumps(values, sort_keys=True).encode()
    descriptor = dumps([template, scope_fields, slots, body_location], sort_keys=True).encode()
    if len(arguments) + len(descriptor) > SHARD_BYTES:
        return None
    return HistoryPage(len(payload), sha256(payload).hexdigest(), body=body, packed=arguments,
                       codec=5, scan_start=scan_start, template=_encode_body(descriptor))


def prepare_page(kind, raw=None, *, payload=None, scope=None, observer=False, read_ref=None):
    if raw is None:
        if payload is None or kind not in _HISTORY_EVENTS | {"answer"} and (
                kind != "native_record" or b'"thread/items/list"' not in payload):
            return None
        try:
            raw = json.loads(payload)
        except (ValueError, RecursionError):
            return None
    if not isinstance(raw, dict):
        return None
    result = _result(raw) if kind == "native_record" else None
    field = "result"
    if kind == "answer":
        for key in ("text", "unseparated_text"):
            if isinstance(raw.get(key), str) and len(raw[key]) >= 1024:
                result, field = raw[key], key
                break
    is_probe_rpc = kind == "native_record" and raw.get("direction") in {"in", "out"} and raw.get("method") in _PROBE_METHODS
    probe = observer and (is_probe_rpc or kind in _PROBE_EVENTS | _HISTORY_EVENTS)
    if result is None and kind not in _HISTORY_EVENTS and not probe:
        return None
    try:
        canonical = dumps(raw, sort_keys=True).encode("utf-8")
    except (ValueError, RecursionError):
        return None
    payload = canonical if payload is None else payload
    scope = scope or {key: raw.get(key) for key in _SCOPE}
    if probe and canonical == payload:
        body = _encode_body(dumps(result, sort_keys=True).encode()) if result is not None else None
        if page := _probe_template(kind, raw, scope, read_ref, payload, body, field):
            return page
    dictionary = _dictionary(scope)
    if result is not None and (page := _split_body(payload, result, dumps(field).encode() + b":", dictionary)) is not None:
        return page
    template = raw.copy()
    if (read_ref is not None and payload == canonical and kind != "native_record"
            and all(type(raw.get(key)) is not int for key in _REFERENCE_FIELDS)):
        for key in _REFERENCE_FIELDS:
            if isinstance(ref := raw.get(key), dict) and ref == read_ref(ref.get("event_id")):
                template[key] = ref["event_id"]
    changed = template != raw
    encoded = _compress(dumps(template, sort_keys=True).encode() if changed else payload, dictionary)
    if len(encoded) >= len(payload) or len(encoded) > SHARD_BYTES:
        return None
    scan = raw.get("scan_ref") if kind == "history_page_consumed" else None
    scan_start = template.get("scan_ref") if isinstance(scan, dict) and type(template.get("scan_ref")) is int else None
    if kind == "history_page_consumed" and scan_start is None:
        return None
    return HistoryPage(len(payload), sha256(payload).hexdigest(), packed=encoded, codec=4 if changed else 3,
                       scan_start=scan_start)


def _body_record(db, body):
    row = db.execute("SELECT * FROM codex_history_body WHERE sha256=?", (body.digest,)).fetchone()
    if row is None:
        return None
    if row["bytes"] != body.length:
        raise StateError("Codex history body disagrees with its content address")
    if (row["written_bytes"] != row["encoded_bytes"]
            and (row["codec"], row["encoded_bytes"], row["encoded_sha256"]) != (
                body.codec, len(body.encoded), body.encoded_digest)):
        raise StateError("Codex history body disagrees with its saved staging format")
    return row


def stage_body(db, body):
    """Write one bounded shard. Its contents can be reused after interruption."""
    row = _body_record(db, body)
    if row is None:
        ident = db.execute("""
            INSERT INTO codex_history_body(sha256,bytes,codec,encoded_sha256,encoded_bytes,written_bytes)
            VALUES(?,?,?,?,?,0) RETURNING body_id
        """, (body.digest, body.length, body.codec, body.encoded_digest, len(body.encoded))).fetchone()[0]
        start = 0
    else:
        ident, start = row["body_id"], row["written_bytes"]
        if start == row["encoded_bytes"]:
            return ident, True
    if start % CHUNK_BYTES:
        raise StateError("Invalid Codex history body staging frontier")
    end = min(start + SHARD_BYTES, len(body.encoded))
    db.executemany("INSERT INTO codex_history_chunk VALUES(?,?,?)", (
        (ident, offset, body.encoded[offset:min(offset + CHUNK_BYTES, end)])
        for offset in range(start, end, CHUNK_BYTES)
    ))
    db.execute("UPDATE codex_history_body SET written_bytes=? WHERE body_id=?", (end, ident))
    return ident, end == len(body.encoded)


def completed_body(db, body):
    row = _body_record(db, body)
    if row is not None and row["written_bytes"] == row["encoded_bytes"]:
        return row["body_id"]
    return None


def verify_staged_body(db, body):
    """Verify reusable chunks in a read snapshot before publishing a receipt."""
    row = _body_record(db, body)
    if row is None:
        return None
    ident, written = row["body_id"], row["written_bytes"]
    if (row["codec"], row["encoded_bytes"], row["encoded_sha256"]) != (body.codec, len(body.encoded), body.encoded_digest):
        original = zlib.decompress(body.encoded) if body.codec else body.encoded
        if decode_body(db, ident) != original:
            raise StateError("Codex history body failed verification")
        return ident
    frontier = 0
    encoded = memoryview(body.encoded)
    for offset, data in db.execute(
        "SELECT offset,data FROM codex_history_chunk WHERE body_id=? ORDER BY offset", (ident,),
    ):
        end = min(offset + CHUNK_BYTES, written)
        if offset != frontier or end <= offset or encoded[offset:end] != data:
            raise StateError("Codex history chunk failed verification")
        frontier = end
    if frontier != written:
        raise StateError("Codex history chunks do not reach the saved frontier")
    return ident if written == row["encoded_bytes"] else None


def decode_body(db, body_id):
    row = db.execute("SELECT * FROM codex_history_body WHERE body_id=?", (body_id,)).fetchone()
    if row is None or row["written_bytes"] != row["encoded_bytes"]:
        return None
    parts = []
    size = 0
    for offset, data in db.execute(
        "SELECT offset,data FROM codex_history_chunk WHERE body_id=? ORDER BY offset", (body_id,),
    ):
        if (offset != size or not isinstance(data, bytes)
                or len(data) != min(CHUNK_BYTES, row["encoded_bytes"] - size)):
            return None
        size += len(data)
        parts.append(data)
    encoded = b"".join(parts)
    if size != row["encoded_bytes"] or sha256(encoded).digest() != row["encoded_sha256"]:
        return None
    if row["codec"] == 1:
        try:
            dec = zlib.decompressobj()
            body = dec.decompress(encoded, row["bytes"] + 1)
        except (OverflowError, zlib.error):
            return None
        if not dec.eof or dec.unused_data:
            return None
    elif row["codec"] == 0:
        body = encoded
    else:
        return None
    return body if len(body) == row["bytes"] and sha256(body).digest() == row["sha256"] else None


def decode_payload(db, row, *, body_reader=None):
    """Read and verify the original bytes of either evidence layout."""
    if row is None:
        return None
    payload = row["payload"]
    if payload is None and db is not None and "pack_kind" in row.keys():
        if body_reader is None:
            def body_reader(body_id):
                return decode_body(db, body_id)

        if row["pack_kind"] == 5:
            payload = _decode_probe(db, row, body_reader)
        elif row["pack_kind"] in (1, 2):
            prefix, suffix = row["page_prefix"], row["page_suffix"]
            if row["pack_kind"] == 2:
                prefix = _uncompress(prefix, _dictionary(row), row["bytes"])
            if not isinstance(prefix, bytes) or not isinstance(suffix, bytes):
                return None
            body = body_reader(row["body_id"])
            if body is None:
                return None
            payload = prefix + body + suffix
        elif row["pack_kind"] in (3, 4):
            payload = _uncompress(row["packed"], _dictionary(row), row["bytes"])
            if payload is not None and row["pack_kind"] == 4:
                try:
                    raw = json.loads(payload)
                    for key in _REFERENCE_FIELDS:
                        if type(raw.get(key)) is int:
                            ref = record_ref(db, raw[key])
                            if ref is None:
                                return None
                            raw[key] = ref
                    payload = dumps(raw, sort_keys=True).encode()
                except (TypeError, ValueError, AttributeError, RecursionError):
                    return None
    if isinstance(payload, bytes) and len(payload) == row["bytes"] and sha256(payload).hexdigest() == row["sha256"]:
        return payload
    return None


def _decode_probe(db, row, read_body):
    try:
        raw, scope_fields, slots, body_location = json.loads(read_body(row["template_id"]))
        for key in scope_fields:
            raw[key] = row[key]
        for (parent, key, reference), value in zip(slots, json.loads(row["packed"]), strict=True):
            if reference:
                value = record_ref(db, value)
                if value is None:
                    return None
            container = raw if parent is None else raw[parent]
            container[key] = value
        if body_location is not None:
            parent, key = body_location
            container = raw if parent is None else raw[parent]
            container[key] = json.loads(read_body(row["body_id"]))
        return dumps(raw, sort_keys=True).encode()
    except (TypeError, ValueError, KeyError, RecursionError):
        return None
