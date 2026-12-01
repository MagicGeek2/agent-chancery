"""Read independently stored Codex originals by their public references."""

from hashlib import sha256
import json

from mcp_cases import codex_evidence_rows, ref


def codex_original(lab, reference, *, bound_to):
    [record] = codex_evidence_rows(lab, "event_id=?", (reference["event_id"],))
    task, operation, turn, connection, kind, payload, size, digest = (record[key] for key in (
        "task_id", "operation_id", "turn_id", "connection_id", "kind", "payload", "bytes", "sha256",
    ))
    assert kind == "native_record"
    assert len(payload) == size == reference["byte_length"]
    assert sha256(payload).hexdigest() == digest == reference["sha256"]
    original = json.loads(payload)
    assert ref(original) == ref(dict(task_id=task, operation_id=operation, turn_id=turn))
    assert original["connection_id"] == connection
    assert all(original[key] == value for key, value in bound_to.items()), (original, bound_to)
    return original
