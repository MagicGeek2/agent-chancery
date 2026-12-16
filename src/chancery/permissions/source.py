"""Verify and retain the exact UTF-8 permission source."""

from hashlib import sha256
import json
import os
from pathlib import Path
import stat
import sys
import tempfile

from chancery.state import _ensure_dir, _sync_dir

IDENTITY = ("task_id", "operation_id", "turn_id", "session_id", "connection_id")
BINDING = (*IDENTITY, "request_id", "tool_call_id", "request_native_record_ref")


def source_text(value):
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False)
    # A native display can cut a UTF-16 surrogate pair. Keep its JSON escape
    # without changing the complete Unicode text elsewhere in the document.
    return text.encode("utf-8", "backslashreplace").decode("utf-8")


def _unique(pairs):
    obj = {}
    for key, item in pairs:
        if key in obj:
            raise ValueError("Duplicate permission JSON field")
        obj[key] = item
    return obj


def _constant(value):
    raise ValueError(f"Invalid permission JSON constant: {value}")


def no_duplicate_json(text):
    return json.loads(text, object_pairs_hook=_unique, parse_constant=_constant)


def native_callback_envelope(frame, provider):
    """Codex app-server requests may omit the JSON-RPC version on the wire."""
    return isinstance(frame, dict) and (
        frame.get("jsonrpc") == "2.0" or provider == "codex" and "jsonrpc" not in frame
    )


def _object(value):
    return value if isinstance(value, dict) else {}


def _text(value):
    return isinstance(value, str) and bool(value)


def native_id(value):
    return type(value) is int or _text(value)


def _same(left, right):
    return type(left) is type(right) and left == right


def validate_document(document):
    document = _object(document)
    if document.get("representation") == "native_callback_v1":
        return _validate_callback_document(document)
    binding = _object(document.get("binding"))
    request = _object(document.get("request"))
    params = _object(request.get("params"))
    tool = _object(params.get("toolCall"))
    ident = binding.get("native_request_id")
    seq = request.get("observed_sequence")
    if (document.get("representation") != "raw_updates"
            or not all(_text(binding.get(key)) for key in BINDING)
            or not native_id(ident) or not _same(request.get("native_request_id"), ident)
            or any(request.get(key) != binding[key] for key in (*IDENTITY, "request_id"))
            or request.get("kind") != "permission" or request.get("method") != "session/request_permission"
            or not _text(request.get("origin")) or request.get("native_record_ref") != binding["request_native_record_ref"]
            or params.get("sessionId") != binding["session_id"] or tool.get("toolCallId") != binding["tool_call_id"]
            or type(seq) is not int or seq < 1):
        raise ValueError("Invalid original permission request or binding")
    updates = document.get("updates")
    count = document.get("update_count")
    if not isinstance(updates, list) or type(count) is not int or count != len(updates):
        raise ValueError("Permission update count does not match")
    previous = 0
    refs = set()
    for raw_update in updates:
        update = _object(raw_update)
        observed = update.get("observed_sequence")
        ref = update.get("native_record_ref")
        data = _object(update.get("data"))
        if (any(update.get(key) != binding[key] for key in IDENTITY)
                or data.get("toolCallId") != binding["tool_call_id"]
                or data.get("sessionUpdate") not in ("tool_call", "tool_call_update")
                or type(observed) is not int or observed <= previous or observed == seq
                or not _text(ref) or ref in refs or ref == binding["request_native_record_ref"]):
            raise ValueError("Invalid original permission update binding or order")
        previous = observed
        refs.add(ref)
    for key, index in (("first_ref", 0), ("last_ref", -1)):
        if key not in document or document[key] != (updates[index]["native_record_ref"] if updates else None):
            raise ValueError("Permission update endpoint does not match")
    return document


def _validate_callback_document(document):
    binding = _object(document.get("binding"))
    request = _object(document.get("request"))
    params = _object(request.get("params"))
    ident = binding.get("native_request_id")
    method = request.get("method")
    if (not all(_text(binding.get(key)) for key in BINDING)
            or not native_id(ident) or not _same(request.get("native_request_id"), ident)
            or any(request.get(key) != binding[key] for key in (*IDENTITY, "request_id"))
            or request.get("kind") not in ("permission", "question")
            or not _text(request.get("origin")) or request.get("native_record_ref") != binding["request_native_record_ref"]
            or type(request.get("observed_sequence")) is not int or request["observed_sequence"] < 1
            or document.get("updates") != [] or type(document.get("update_count")) is not int
            or document["update_count"] != 0 or any(key not in document or document[key] is not None
                                                   for key in ("first_ref", "last_ref"))):
        raise ValueError("Invalid original native callback binding")
    if method == "elicitation/create":
        if request["kind"] != "question" or params.get("sessionId") != binding["session_id"]:
            raise ValueError("Invalid ACP form binding")
    else:
        from chancery.native.codex.callbacks import decode_callback
        from chancery.native.codex.connection import CodexError

        if params.get("threadId") != binding["session_id"]:
            raise ValueError("Invalid Codex callback thread")
        try:
            callback = decode_callback(method, params, document.get("file_changes"))
        except CodexError as exc:
            raise ValueError("Invalid Codex callback scope") from exc
        if callback.kind != request["kind"] or callback.scope_sha256 != document.get("scope_sha256"):
            raise ValueError("Invalid Codex callback review")
        if "scope_native_record_ref" in document:
            ref = _object(document["scope_native_record_ref"])
            digest = ref.get("sha256")
            if (callback.changes is None or ref.get("source") != "codex_app_server"
                    or ref.get("connection_id") != binding["connection_id"]
                    or ref.get("native_turn_id") != params.get("turnId")
                    or type(ref.get("owner_epoch")) is not int or ref["owner_epoch"] < 1
                    or type(ref.get("sequence")) is not int or ref["sequence"] < 1
                    or not _text(ref.get("method")) or not isinstance(digest, str) or len(digest) != 64
                    or any(char not in "0123456789abcdef" for char in digest)):
                raise ValueError("Invalid Codex file scope reference")
    return document


def frontier(document):
    return max(document["request"]["observed_sequence"],
               document["updates"][-1]["observed_sequence"] if document["updates"] else 0)


def verified_source(path, expected_sha, *, task_id, request_id):
    raw = _private_bytes(Path(path))
    if sha256(raw).hexdigest() != expected_sha:
        raise ValueError("Permission source digest does not match")
    text = raw.decode("utf-8")
    document = validate_document(no_duplicate_json(text))
    binding = document["binding"]
    if binding["task_id"] != task_id or binding["request_id"] != request_id:
        raise ValueError("Permission source belongs to another task or request")
    return raw, text, document


def _private_bytes(path):
    parts = path.parts[1:] if path.is_absolute() else path.parts
    if not parts or ".." in parts:
        raise ValueError("Invalid permission source path")
    directory = os.open(path.anchor if path.is_absolute() else ".", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in parts[:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            os.close(directory)
            directory = child
        descriptor = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        with os.fdopen(descriptor, "rb") as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_uid != os.getuid() or before.st_mode & 0o7077:
                raise ValueError("Permission source must be a private regular file owned by the current user")
            raw = stream.read()
            after = os.fstat(stream.fileno())
            if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
                    after.st_size, after.st_mtime_ns, after.st_ctime_ns) or len(raw) != before.st_size:
                raise ValueError("Permission source changed while reading")
            return raw
    finally:
        os.close(directory)


def atomic_output(path, raw, *, replace=True):
    descriptor, name = tempfile.mkstemp(prefix=".permission-", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        if replace:
            os.replace(temporary, path)
        else:
            os.link(temporary, path, follow_symlinks=False)
        _sync_dir(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def retain(store, document):
    text = source_text(document) + "\n"
    raw = text.encode("utf-8")
    digest = sha256(raw).hexdigest()
    binding = document["binding"]
    directory = store / "permissions" / binding["request_id"]
    _ensure_dir(directory)
    path = directory / f"{digest}.json"
    try:
        atomic_output(path, raw, replace=False)
    except FileExistsError:
        existing, _, _ = verified_source(path, digest, task_id=binding["task_id"],
                                         request_id=binding["request_id"])
        if existing != raw:
            raise ValueError("Existing permission source has different bytes")
        _sync_dir(directory)
    _sync_dir(directory.parent)
    return (digest, path.relative_to(store).as_posix(), len(raw), len(text), frontier(document),
            document["update_count"], source_text(binding))


def snapshot_path(store, row):
    relative = f"permissions/{row['request_id']}/{row['sha256']}.json"
    if row["file_rel"] != relative:
        raise ValueError("Permission source location does not match its identity")
    return store / relative


def read_snapshot(store, row, task_id):
    raw, text, document = verified_source(snapshot_path(store, row), row["sha256"],
                                          task_id=task_id, request_id=row["request_id"])
    if (len(raw) != row["bytes"] or len(text) != row["characters"] or frontier(document) != row["through_seq"]
            or document["update_count"] != row["update_count"]
            or source_text(document["binding"]) != row["binding_json"]):
        raise ValueError("Permission source differs from the indexed snapshot")
    return text, document


def reference(store, row):
    path = snapshot_path(store, row)
    binding = json.loads(row["binding_json"])
    params = {"snapshot_file": str(path), "task_id": binding["task_id"], "request_id": binding["request_id"],
              "expected_source_sha256": row["sha256"]}
    argv = [sys.executable, "-I", "-m", "chancery.cli", "permission", "fetch"]
    for name, value in params.items():
        argv.extend(("--" + name.replace("_", "-"), value))
    return {"binding": binding, "snapshot_file": str(path), "source_snapshot_sha256": row["sha256"],
            "source_bytes": row["bytes"], "source_characters": row["characters"], "update_count": row["update_count"],
            "reader": {"argv": argv, "output_argument": "--output"}}
