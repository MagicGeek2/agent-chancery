"""Build fixed permission originals from indexed durable native facts."""

from contextlib import ExitStack
import json
import os
from pathlib import PurePosixPath

from chancery.state import StateError, _open_private
from chancery.state.journal import JournalCorrupt, Member
from .review import make_review
from .source import (
    IDENTITY, frontier, no_duplicate_json, read_snapshot, reference, retain, source_text, validate_document,
)

SOURCE_ERRORS = (OSError, ValueError, RecursionError, StateError, JournalCorrupt)


def request_binding(row, facts, turn, session_id):
    ref = facts["native_record_ref"]
    return {**{key: row[key] for key in ("task_id", "operation_id", "turn_id", "request_id")},
            "session_id": session_id, "connection_id": turn["connection_id"],
            "tool_call_id": facts["tool_call_id"], "native_request_id": json.loads(row["native_rpc_json"]),
            "request_native_record_ref": _ref_text(ref)}


def _ref_text(ref):
    return f"{ref['file_rel']}:{ref['seq']}"


def latest_frontier(db, request, facts):
    return db.execute(
        "SELECT coalesce(max(seq),?) FROM permission_tool_event WHERE turn_id=? AND tool_call_id=? AND seq>?",
        (facts["native_record_ref"]["seq"], request["turn_id"], facts["tool_call_id"], facts["native_record_ref"]["seq"]),
    ).fetchone()[0]


def _inputs(db, task_id, request_id):
    row = db.execute("SELECT i.*,t.connection_id,s.native_session_id FROM interaction i "
                     "JOIN turn t ON t.turn_id=i.turn_id JOIN native_session s ON s.session_key=t.session_key "
                     "WHERE i.task_id=? AND i.request_id=? AND i.state='pending'", (task_id, request_id)).fetchone()
    if row is None:
        return None
    facts = json.loads(row["review_json"])
    binding = request_binding(row, facts, row, row["native_session_id"])
    request_seq = facts["native_record_ref"]["seq"]
    # The committed index names only this callback and its tool updates. Read
    # each relevant gzip range once, independently of other turns/tools.
    entries = db.execute(
        "SELECT m.*,e.seq,e.member_ordinal FROM native_event e "
        "JOIN native_member m ON m.task_id=e.task_id AND m.first_seq=e.member_first_seq "
        "WHERE e.task_id=? AND e.seq IN (SELECT seq FROM permission_tool_event WHERE turn_id=? AND tool_call_id=? "
        "UNION ALL SELECT ?) ORDER BY e.seq",
        (task_id, row["turn_id"], binding["tool_call_id"], request_seq),
    ).fetchall()
    count = db.execute("SELECT count(*) FROM permission_tool_event WHERE turn_id=? AND tool_call_id=?",
                       (row["turn_id"], binding["tool_call_id"])).fetchone()[0]
    other = db.execute("SELECT 1 FROM interaction WHERE turn_id=? AND request_id<>? "
                       "AND json_extract(review_json,'$.tool_call_id')=? LIMIT 1",
                       (row["turn_id"], request_id, binding["tool_call_id"])).fetchone()
    previous = db.execute(
        "SELECT 1 FROM turn t JOIN permission_tool_event e ON e.turn_id=t.turn_id "
        "WHERE t.session_key=(SELECT session_key FROM turn WHERE turn_id=?) AND t.turn_id<>? "
        "AND e.tool_call_id=? AND e.seq<? LIMIT 1",
        (row["turn_id"], row["turn_id"], binding["tool_call_id"], request_seq),
    ).fetchone()
    return row, facts, binding, entries, count, bool(other), bool(previous)


def _records(store, entries, binding):
    key = None
    with ExitStack() as opened:
        files = {}
        for entry in entries:
            candidate = entry["file_rel"], entry["first_seq"]
            if candidate != key:
                location = PurePosixPath(entry["file_rel"])
                if (location.is_absolute() or len(location.parts) != 3
                        or location.parts[:2] != ("native", binding["task_id"]) or ".." in location.parts
                        or not location.name.endswith(".jsonl.gz")):
                    raise ValueError("Native permission source escaped its task journal")
                member = Member(*(entry[name] for name in (
                    "task_id", "first_seq", "file_rel", "byte_offset", "byte_length", "sha256", "record_count")))
                if location not in files:
                    fd = _open_private(store / location, os.O_RDONLY)
                    opened.callback(os.close, fd)
                    files[location] = fd
                frames = member.read_records(files[location])
                key = candidate
            ordinal = entry["member_ordinal"]
            if not 0 <= ordinal < len(frames):
                raise ValueError("Invalid native permission record index")
            record = frames[ordinal]
            if (entry["seq"] != record["seq"] or record["direction"] != "in" or record["origin"] != "acp"
                    or not record.get("well_formed")
                    or any(record[key] != binding[key] for key in ("connection_id", "operation_id", "turn_id"))):
                raise ValueError("Permission source frame belongs to another native turn")
            message = no_duplicate_json(record["raw"])
            if message["jsonrpc"] != "2.0" or message["params"].get("sessionId") != binding["session_id"]:
                raise ValueError("Permission source frame belongs to another native session")
            yield record, member.ref(record), message


def _document(store, facts, binding, entries, count):
    ids = {key: binding[key] for key in IDENTITY}
    request, updates = None, []
    for record, ref, message in _records(store, entries, binding):
        evidence = {**ids, "observed_sequence": record["seq"], "native_record_ref": _ref_text(ref)}
        if ref == facts["native_record_ref"]:
            if (message["method"] != "session/request_permission"
                    or type(message.get("id")) is not type(binding["native_request_id"])
                    or message["id"] != binding["native_request_id"]
                    or source_text(message["params"]) != source_text(facts["params"])):
                raise ValueError("Retained permission callback differs from the indexed request")
            request = {**evidence, "origin": "native_callback", "kind": "permission", "method": message["method"],
                       "native_request_id": message["id"], "request_id": binding["request_id"], "params": message["params"]}
        else:
            if message["method"] != "session/update" or "id" in message:
                raise ValueError("Retained tool update format is invalid")
            updates.append({**evidence, "data": message["params"]["update"]})
    return validate_document({"representation": "raw_updates", "binding": binding, "request": request,
                              "updates": updates, "update_count": count,
                              "first_ref": updates[0]["native_record_ref"] if updates else None,
                              "last_ref": updates[-1]["native_record_ref"] if updates else None})


def publish_reviews(controller, request_ids):
    state, task_id = controller.state, controller.task_id
    retry = set()
    changed = False
    for request_id in sorted(request_ids):
        with state.read() as db:
            task = controller._owned(db)
            data = _inputs(db, task_id, request_id)
        if data is None:
            continue
        row, facts, binding, entries, count, other, previous = data
        latest = max(facts["native_record_ref"]["seq"], entries[-1]["seq"] if entries else 0)
        document, stored, reason = None, None, None
        facts.pop("source_error", None)
        try:
            document = _document(state.store, facts, binding, entries, count)
            if frontier(document) != latest:
                raise ValueError("Native permission source frontier does not match")
        except (*SOURCE_ERRORS, KeyError, TypeError) as exc:
            document = None
            reason = "permission_source_unavailable"
            facts["source_error"] = type(exc).__name__
        if document is not None:
            try:
                metadata = retain(state.store, document)
                stored = dict(zip(("sha256", "file_rel", "bytes", "characters", "through_seq", "update_count",
                                   "binding_json"), metadata, strict=True), request_id=request_id)
                read_snapshot(state.store, stored, task_id)
                if other or previous and not any(update["data"]["sessionUpdate"] == "tool_call"
                                                 and update["observed_sequence"] < document["request"]["observed_sequence"]
                                                 for update in document["updates"]):
                    reason = "native_permission_tool_scope_ambiguous"
            except SOURCE_ERRORS as exc:
                if isinstance(exc, OSError):
                    retry.add(request_id)
                stored = document = None
                reason = "permission_source_unavailable"
                facts["source_error"] = type(exc).__name__
        review = make_review(binding, facts["params"], document, stored, latest, task["workspace"],
                             reason=reason, provider=task["provider"])
        facts.update(permission_review=review, review_generation=row["generation"],
                     source_write_pending=request_id in retry)
        facts["snapshot_metadata"] = stored
        revised = source_text(facts)
        if revised == row["review_json"]:
            continue
        with state.write() as db:
            controller._owned(db)
            if stored is not None:
                db.execute("INSERT OR IGNORE INTO permission_snapshot VALUES (?,?,?,?,?,?,?,?)", (request_id, *metadata))
            db.execute("UPDATE interaction SET review_json=? WHERE request_id=? AND generation=? AND state='pending'",
                       (revised, request_id, row["generation"]))
            db.execute("UPDATE task SET revision=revision+1 WHERE task_id=?", (task_id,))
            changed = True
    return retry, changed


def public_review(store, facts, generation):
    review = facts.get("permission_review")
    if review is None or facts["review_generation"] != generation:
        return None
    if store is not None and review["status"] in {"full_read_required", "review_required"} and facts["snapshot_metadata"]:
        # The indexed metadata was already verified and committed with the review.
        return review | {"snapshot_ref": reference(store, facts["snapshot_metadata"])}
    return review


def public_request(row, facts, permission_review):
    item = {"request_id": row["request_id"], "kind": facts["kind"], "method": row["method"],
            "native_record_ref": facts["native_record_ref"], "generation": row["generation"]}
    if facts["kind"] == "question":
        return {**item, "params": facts["params"]}
    return {**item, "permission_review": permission_review}
