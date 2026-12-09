"""Fixed Mode B reviews and byte-preserving replies."""

from dataclasses import dataclass, field
from hashlib import sha256

from chancery.common import ToolError, fingerprint, rpc_id
from chancery.state.modeb_schema import load_json
from chancery.state.modeb_store import Review
from .review import ALLOW, make_review
from .source import frontier, native_callback_envelope, no_duplicate_json, reference, source_text, validate_document, verified_source


@dataclass(frozen=True)
class ToolUpdate:
    seq: int
    raw: bytes
    data: dict

    @property
    def native_ref(self):
        return f"receive:{self.seq}:{sha256(self.raw).hexdigest()}"


@dataclass
class CallbackCapture:
    ref: object
    native: object
    seq: int
    raw: bytes
    frame: dict
    workspace: str
    kind: str = "permission"
    updates: list[ToolUpdate] = field(default_factory=list)
    evidence_complete: bool = True
    codex: object = None
    file_changes: list | None = None
    reply_pending: bool = False

    @property
    def request_id(self):
        return fingerprint([self.native.connection_id, self.frame["method"], self.frame["id"]])[:32]

    @property
    def method(self):
        return self.frame["method"]

    @property
    def params(self):
        return self.frame.get("params", {})

    @property
    def tool_id(self):
        if self.method == "session/request_permission":
            return self.params["toolCall"]["toolCallId"]
        if self.codex is not None:
            return self.params.get("itemId") or self.request_id
        return self.params.get("toolCallId") or self.request_id

    def document(self):
        scope = {"task_id": self.ref.task_id, "operation_id": self.ref.operation_id, "turn_id": self.ref.turn_id,
                 "session_id": self.native.session_id, "connection_id": self.native.connection_id}
        request_ref = f"receive:{self.seq}:{sha256(self.raw).hexdigest()}"
        binding = {**scope, "request_id": self.request_id, "native_request_id": self.frame["id"],
                   "tool_call_id": self.tool_id, "request_native_record_ref": request_ref}
        request = {**scope, "request_id": self.request_id, "native_request_id": self.frame["id"],
                   "kind": "permission" if self.method == "session/request_permission" else self.kind,
                   "method": self.method, "origin": "native_callback", "native_record_ref": request_ref,
                   "observed_sequence": self.seq, "params": self.params}
        updates = [{**scope, "observed_sequence": item.seq, "native_record_ref": item.native_ref, "data": item.data}
                   for item in self.updates]
        representation = "raw_updates" if self.method == "session/request_permission" else "native_callback_v1"
        result = {"representation": representation, "binding": binding, "request": request,
                  "updates": updates, "update_count": len(updates),
                  "first_ref": updates[0]["native_record_ref"] if updates else None,
                  "last_ref": updates[-1]["native_record_ref"] if updates else None}
        if self.codex is not None:
            result.update(scope_sha256=self.codex.scope_sha256, file_changes=self.file_changes)
        return validate_document(result)

    def record(self, tx):
        fields = {"kind": self.kind, "tool_call_id": self.tool_id, "evidence_complete": self.evidence_complete}
        if self.codex is not None:
            fields["options"] = [{k: item[k] for k in ("option_id", "respondable") if k in item}
                                 for item in self.codex.options]
        else:
            options = self.params.get("options")
            fields["options"] = [{"option_id": item["optionId"], "kind": item.get("kind")}
                                 for item in options if isinstance(item, dict)
                                 and isinstance(item.get("optionId"), str)] if isinstance(options, list) else []
        request = tx.record_interaction(
            self.ref, part="request", body=self.raw, seq=self.seq, generation=1,
            conn=self.native.connection_id, request_id=self.request_id, method=self.method, rpc=self.frame["id"],
            binding=fields,
        )
        for item in self.updates:
            tx.record_interaction(
                self.ref, part="update", body=item.raw, seq=item.seq, generation=request.generation,
                conn=self.native.connection_id, request_id=self.request_id, part_key=f"receive:{item.seq}",
                binding={"kind": self.kind, "tool_call_id": self.tool_id, "native_record_ref": item.native_ref},
            )
        if not native_callback_envelope(self.frame, self.ref.provider):
            return None
        document = self.document()
        return tx.freeze_review(
            self.ref, self.request_id, (source_text(document) + "\n").encode("utf-8"),
            generation=request.generation, latest_frontier=frontier(document),
        )

    def reply(self, review, *, review_sha256=None, source_snapshot_sha256=None,
              option_id=None, action="accept", content=None):
        if review is None or not self.evidence_complete:
            raise ToolError("permission_review_required", "The original callback evidence is incomplete",
                            request_id=self.request_id)
        if self.kind == "permission" and (review_sha256 != review.review_sha
                                         or source_snapshot_sha256 != review.source_sha):
            raise ToolError("permission_review_required", "Reply requires the current review and source SHA-256",
                            request_id=self.request_id)
        if self.codex is not None:
            from chancery.native.codex.callbacks import build_reply

            return build_reply(self.codex, option_id=option_id, action=action, content=content)
        from .respond import _response

        result, choice = _response({"method": self.method}, {"params": self.params, "kind": self.kind},
                                   {"task_id": self.ref.task_id, "request_id": self.request_id},
                                   option_id=option_id, action=action, content=content)
        if choice in ALLOW:
            document = self.document()
            review_status = make_review(document["binding"], self.params, document,
                                        {"sha256": review.source_sha, "through_seq": review.latest_frontier,
                                         "update_count": document["update_count"]},
                                        review.latest_frontier, self.workspace, provider=self.ref.provider)
            if review_status["status"] not in ("ready", "full_read_required"):
                raise ToolError("permission_review_required", "The native approval scope could not be verified",
                                request_id=self.request_id, reason=review_status["reason"])
        return result


def callback_frame(raw):
    frame = no_duplicate_json(raw.decode("utf-8"))
    if (not isinstance(frame, dict) or not rpc_id(frame.get("id"))
            or not isinstance(frame.get("method"), str) or not isinstance(frame.get("params"), dict)):
        raise ValueError("Invalid native callback bytes")
    return frame


def _request_rows(db, operation_id):
    return db.execute("""
        SELECT i.request_id,i.part,i.sha,i.generation,i.binding,i.method,i.state,
               a.phase AS reply_phase,
               (SELECT max(u.seq) FROM interaction u WHERE u.parent=i.id AND u.part='update') AS latest_update,
               (SELECT json_extract(e.facts,'$.state') FROM delivery e
                WHERE e.op=o.id AND e.state='event' AND e.event_key='interaction_status'
                  AND json_extract(e.facts,'$.request_id')=i.request_id ORDER BY e.id DESC LIMIT 1) AS native_state
        FROM operation o JOIN interaction i ON i.op=o.id LEFT JOIN action a ON a.interaction=i.id AND a.kind='reply'
        WHERE o.operation_id=? AND i.part IN ('request','snapshot')
        ORDER BY i.id
    """, (operation_id,))


def interaction_heads(db, ref, *, reply_available):
    requests = {}
    for row in _request_rows(db, ref.operation_id):
        if row["part"] == "request":
            binding = load_json(row["binding"])
            requests[row["request_id"]] = {
                "request_id": row["request_id"], "kind": binding.get("kind", "permission"),
                "generation": row["generation"], "state": (row["state"]
                    if row["state"] in ("resolved", "unobservable") else row["native_state"] or row["reply_phase"] or "pending"),
                "evidence_complete": binding.get("evidence_complete") is True and row["state"] != "unobservable",
                "latest_update": row["latest_update"] or 0,
                "options": binding.get("options", []),
                "method": row["method"], "respondable": False,
            }
        elif (request := requests.get(row["request_id"])) is not None:
            binding = load_json(row["binding"])
            request.update(review_sha256=binding["review_sha"], source_snapshot_sha256=row["sha"].hex(),
                           latest_native_frontier=binding["latest_frontier"])
            request["respondable"] = (reply_available and request["evidence_complete"]
                                      and request["state"] in ("pending", "not_sent")
                                      and request["latest_update"] <= binding["latest_frontier"])
    return list(requests.values())


def read_permission(db, store, ref, request_id, want_sha=None):
    row = db.execute("""
        SELECT s.*,r.seq AS request_seq,
               (SELECT max(seq) FROM interaction u WHERE u.parent=r.id AND u.part='update') AS latest_update
        FROM operation o JOIN interaction r ON r.op=o.id AND r.part='request'
        JOIN interaction s ON s.parent=r.id AND s.op=r.op AND s.conn=r.conn
        WHERE o.operation_id=? AND r.request_id=? AND s.request_id=r.request_id AND s.part='snapshot'
            AND (? IS NULL OR s.part_key=?)
        ORDER BY s.seq DESC,s.id DESC LIMIT 1
    """, (ref.operation_id, request_id, want_sha, want_sha)).fetchone()
    if row is None:
        raise ToolError("source_unavailable", "The fixed permission source is unavailable", request_id=request_id)
    source_sha = row["sha"].hex()
    relative = f"permissions/{request_id}/{source_sha}.json"
    try:
        if row["file_rel"] != relative:
            raise ValueError("Invalid permission source location")
        raw, text, doc = verified_source(store / relative, source_sha, task_id=ref.task_id, request_id=request_id)
        if ((doc["binding"]["operation_id"], doc["binding"]["turn_id"], doc["binding"]["connection_id"])
                != (ref.operation_id, ref.turn_id, row["conn"]) or frontier(doc) != row["seq"]):
            raise ValueError("Permission source binding changed")
    except (OSError, ValueError, RecursionError) as exc:
        raise ToolError("source_unavailable", "The fixed permission source failed verification",
                        request_id=request_id) from exc
    review = Review(ref, request_id, load_json(row["binding"])["review_sha"], source_sha, row["generation"],
                    row["seq"], relative)
    source = reference(store, {"request_id": request_id, "sha256": source_sha, "file_rel": relative,
                               "binding_json": source_text(doc["binding"]), "bytes": len(raw),
                               "characters": len(text), "update_count": doc["update_count"]})
    return text, review, source, max(row["request_seq"], row["latest_update"] or 0)
